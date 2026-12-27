<?php

declare(strict_types=1);

namespace Flow\ClickHouse\Client;

use ClickHouse;
use ClickHouseException;
use Fiber;
use Flow\ClickHouse\Exception\QueryException;
use Flow\ClickHouse\Sql\Identifier;
use Flow\ClickHouse\Sql\InputColumn;
use Flow\ClickHouse\Sql\OuterLevelSplitter;
use Generator;
use InvalidArgumentException;
use Throwable;

use function array_all;
use function array_column;
use function array_diff_key;
use function array_filter;
use function array_key_exists;
use function array_keys;
use function array_map;
use function array_pop;
use function array_values;
use function bin2hex;
use function count;
use function extension_loaded;
use function in_array;
use function is_int;
use function is_string;
use function preg_match;
use function random_bytes;
use function sprintf;

final class ClickHouseExtensionTransport implements Transport
{
    private const string HTTP_ADVICE = 'use clickhouse_curl_transport().';

    private const int EXPLAIN_OF_NO_SELECT = 36;

    /** the texts of the extension for a value that it refuses before it sends a row */
    private const string REFUSED_VALUE = '/cannot be assigned to|cannot be negative|cannot be set from|^Invalid \w+(?:\(\d+\))? (?:string|address|value|data)|is not declared|must be|must have|entry must|must consistently|is missing a field|decimal value|Decimal value|is not a valid|string is empty or too long|string contains non-digit|string overflows|string exceeds|UUID format error|exceeds the declared column width|out of range|representable|invalid (?:float|integer) string|is not an array type|inserts? requires?/';

    private const int ROWS_PER_FIBER_SWITCH = 1_000;

    private const array STATEMENTS_OF_TEXT_COLUMNS = ['DESCRIBE', 'DESC', 'EXPLAIN'];

    /** ClickHouse setting in seconds => option of the extension in milliseconds */
    private const int INSERT_BLOCK_ROWS = 10_000;

    private const array TIMEOUT_OPTIONS = [
        'connect_timeout' => 'connect_timeout_ms',
        'max_execution_time' => 'operation_timeout_ms',
        'receive_timeout' => 'receive_timeout_ms',
        'send_timeout' => 'send_timeout_ms',
    ];

    private const string TYPE_IN_A_REFUSAL = '/\b(?:U?Int\d+|Float\d+|Decimal|DateTime64|DateTime|Date32|Date|Time64|Time|FixedString|String|UUID|Bool|IPv[46]|Enum\d+|Tuple|Map|Array)\b/';

    /**
     * @var list<ClickHouse>
     */
    private array $idle = [];

    /**
     * @throws InvalidArgumentException
     */
    public function __construct(
        private readonly ConnectionParameters $parameters,
    ) {
        if (!in_array($parameters->scheme(), ['clickhouse', 'clickhouses'], true)) {
            throw new InvalidArgumentException(sprintf(
                'The connection has the scheme %s://, which is HTTP. The extension transport speaks the native protocol. Use clickhouse_curl_transport() for it, or build the connection for the native protocol: clickhouse_native_connection_params(), or a DSN with clickhouse:// or clickhouses:// and the native port.',
                $parameters->scheme(),
            ));
        }

        if (!extension_loaded('clickhouse')) {
            throw new InvalidArgumentException('The PHP extension "clickhouse" is not loaded. Install it with: pie install iliaal/php_clickhouse, or '
            . self::HTTP_ADVICE);
        }
    }

    public function describe(string $sql, array $parameters = []): array
    {
        return $this->columns(
            'DESCRIBE ' . new OuterLevelSplitter()->asSubquery($sql) . ' SETTINGS print_pretty_type_names = 0',
            $this->extensionParameters($sql, $parameters),
        );
    }

    public function execute(string $sql, array $parameters = []): QuerySummary
    {
        $extensionParameters = $this->extensionParameters($sql, $parameters);
        $splitter = new OuterLevelSplitter();

        if (
            $splitter->firstKeyword($sql) === 'INSERT'
            && preg_match('/^\s*\w+\s+\S/', $splitter->atKeywords($sql, ['FORMAT'])['FORMAT'] ?? '') === 1
        ) {
            throw new InvalidArgumentException('The clickhouse extension cannot send a statement with FORMAT and inline data. Use insert() for the rows, or '
            . self::HTTP_ADVICE);
        }

        $queryId = bin2hex(random_bytes(16));
        $connection = $this->connection($sql);

        try {
            $connection->execute($sql, $extensionParameters, $queryId);
            $statistics = $connection->getStatistics();
        } catch (ClickHouseException $exception) {
            throw $this->failure($connection, $exception, $sql, $queryId);
        }

        $this->idle[] = $connection;

        return new QuerySummary(
            $queryId,
            $statistics['rows_read'],
            $statistics['bytes_read'],
            $statistics['written_rows'],
            $statistics['written_bytes'],
        );
    }

    public function insert(string $table, array $columns, iterable $rows): QuerySummary
    {
        $tableName = Identifier::table($table);
        $identifiers = [];

        foreach ($columns as $column) {
            $identifiers[] = Identifier::column($column, $table);
        }

        if ($rows === []) {
            return new QuerySummary(null, 0, 0, 0, 0);
        }

        $types = array_column(
            $this->columns("DESCRIBE TABLE {$tableName} SETTINGS print_pretty_type_names = 0", []),
            'type',
            'name',
        );
        $inputColumns = [];

        foreach ($columns as $position => $column) {
            if (!array_key_exists($column, $types)) {
                throw Identifier::unknownColumn($table, $column, array_keys($types));
            }

            $inputColumns[$position] = ['name' => $column, 'type' => $types[$column]];
        }

        $caster = new ExtensionInputCaster($inputColumns);
        $queryId = bin2hex(random_bytes(16));
        $connection = null;
        $written = 0;

        foreach (self::blocks($rows) as $block) {
            try {
                $values = $caster->castBlock($block);
            } catch (QueryException $refusal) {
                throw QueryException::refusedValueAfter($refusal, $written);
            }

            $connection ??= $this->connection("INSERT INTO {$tableName}");

            try {
                if ($written === 0) {
                    $connection->writeStart($tableName, $identifiers, $queryId);
                }

                $connection->write($values);
            } catch (ClickHouseException $exception) {
                if (
                    $exception->getServerCode() !== 0
                    || preg_match(self::REFUSED_VALUE, $exception->getMessage()) !== 1
                ) {
                    throw $this->failure($connection, $exception, "INSERT INTO {$tableName}", $queryId);
                }

                // the extension refuses a value before it sends the block, so the connection is still usable
                $this->idle[] = $connection;

                $matches = [];
                $namedType = preg_match(self::TYPE_IN_A_REFUSAL, $exception->getMessage(), $matches) === 1
                    ? $matches[0]
                    : null;
                $holders = array_values(array_filter(
                    $columns,
                    static fn(string $column): bool => (
                        $namedType !== null
                        && preg_match('/\b' . $namedType . '\b/', $types[$column] ?? '') === 1
                    ),
                ));

                throw InputColumn::misplacedDate(
                    $table,
                    $columns,
                    $types,
                    $values,
                    $written + 1,
                    $exception,
                ) ?? QueryException::refusedValueAfter(
                    QueryException::refusedValue(
                        count($holders) === 1 ? $holders : $columns,
                        $exception->getMessage(),
                        "INSERT INTO {$tableName}",
                        $queryId,
                    ),
                    $written,
                );
            } catch (Throwable $error) {
                // PHP throws an Error for an object in a text column, and a check before the insert costs work for each value
                throw InputColumn::misplacedDate($table, $columns, $types, $values, $written + 1, $error) ?? $error;
            }

            $written += count($values);
        }

        if ($connection === null) {
            return new QuerySummary(null, 0, 0, 0, 0);
        }

        try {
            $connection->writeEnd();
        } catch (ClickHouseException $exception) {
            throw $this->failure($connection, $exception, "INSERT INTO {$tableName}", $queryId);
        }

        $this->idle[] = $connection;

        return new QuerySummary($queryId, null, null, $written, null);
    }

    /**
     * @param iterable<array<int, mixed>> $rows
     *
     * @return Generator<int, non-empty-list<array<int, mixed>>>
     */
    private static function blocks(iterable $rows): Generator
    {
        $block = [];

        foreach ($rows as $row) {
            $block[] = $row;

            if (count($block) === self::INSERT_BLOCK_ROWS) {
                yield $block;

                $block = [];
            }
        }

        if ($block !== []) {
            yield $block;
        }
    }

    // a class constant with these flags is resolved when the object is made, before the check for the extension
    private static function fetchMode(): int
    {
        return ClickHouse::DATE_AS_STRINGS | ClickHouse::UUID_WITH_DASHES | ClickHouse::FIXEDSTRING_BINARY;
    }

    public function isConnected(): bool
    {
        try {
            $this->connect('SELECT 1', [
                'receive_timeout_ms' => (int) ((float) ($this->parameters->settings()['connect_timeout'] ?? 5) * 1_000),
            ]);
        } catch (QueryException $exception) {
            return $exception->getCode() === 0 ? false : throw $exception;
        }

        return true;
    }

    public function parameters(): ConnectionParameters
    {
        return $this->parameters;
    }

    public function stream(string $sql, array $parameters = [], array $columns = []): Result
    {
        $extensionParameters = $this->extensionParameters($sql, $parameters);

        $keyword = new OuterLevelSplitter()->firstKeyword($sql) ?? '';

        if (in_array($keyword, ['SHOW', 'EXISTS', 'CHECK'], true)) {
            throw $this->resultWithoutColumnTypes($keyword);
        }

        if (!in_array($keyword, ['SELECT', 'WITH', 'FROM', 'EXPLAIN'], true)) {
            return $this->resultWithoutDescribe($sql, $extensionParameters, $keyword);
        }

        try {
            $columns = $columns === [] ? $this->describe($sql, $parameters) : $columns;
        } catch (QueryException $exception) {
            if ($keyword !== 'EXPLAIN' || $exception->getCode() !== self::EXPLAIN_OF_NO_SELECT) {
                throw $exception;
            }

            return $this->resultWithoutDescribe($sql, $extensionParameters, $keyword);
        }

        $queryId = bin2hex(random_bytes(16));
        $names = [];

        foreach ($columns as $column) {
            if (array_key_exists($column['name'], $names)) {
                throw QueryException::duplicateColumn($column['name'], $sql, $queryId);
            }

            $names[$column['name']] = true;
        }

        $rows = $this->rows($sql, $extensionParameters, new ExtensionResultCaster($columns), $queryId);

        // the query starts here, as over HTTP, and a generator that ended cannot be read again
        return new Result(
            $columns,
            $rows->valid()
                ? $rows
                : (/** @return Generator<int, array<string, mixed>> */ static fn(): Generator => yield from [])(),
            $queryId,
        );
    }

    /**
     * @param array<string, mixed> $extensionParameters
     *
     * @throws QueryException
     *
     * @return list<array{name: string, type: string}>
     */
    private function columns(string $describe, array $extensionParameters): array
    {
        $connection = $this->connection($describe);

        $queryId = bin2hex(random_bytes(16));

        try {
            $rows = $connection->select($describe, $extensionParameters, 0, $queryId, ['readonly' => 2]);
        } catch (ClickHouseException $exception) {
            throw $this->failure($connection, $exception, $describe, $queryId);
        }

        $this->idle[] = $connection;
        $columns = [];

        foreach ($rows as $row) {
            if (is_string($row['name'] ?? null) && is_string($row['type'] ?? null)) {
                $columns[] = ['name' => $row['name'], 'type' => $row['type']];
            }
        }

        return $columns;
    }

    /**
     * @param array<string, int> $options
     *
     * @throws QueryException
     */
    private function connect(string $sql, array $options): ClickHouse
    {
        $port = $this->parameters->port() ?? ($this->parameters->secure() ? 9440 : 9000);
        $timeouts = [];

        foreach (self::TIMEOUT_OPTIONS as $setting => $option) {
            if (array_key_exists($setting, $this->parameters->settings())) {
                $timeouts[$option] = (int) ((float) $this->parameters->settings()[$setting] * 1_000);
            }
        }

        try {
            return new ClickHouse([
                'host' => $this->parameters->host(),
                'port' => $port,
                'user' => $this->parameters->user(),
                'password' => $this->parameters->password() ?? '',
                'database' => $this->parameters->database(),
                'ssl' => $this->parameters->secure(),
                ...$timeouts,
                ...$options,
            ])->setSettings($this->parameters->settings());
        } catch (ClickHouseException $exception) {
            throw $exception->getServerCode() !== 0
                ? QueryException::refusedByServer($exception->getServerCode(), $exception->getMessage(), $sql, null)
                : QueryException::cannotConnectToNativePort(
                    $this->parameters->host() . ':' . $port,
                    $exception->getMessage(),
                    $sql,
                );
        }
    }

    /**
     * @throws QueryException
     */
    private function connection(string $sql): ClickHouse
    {
        return array_pop($this->idle) ?? $this->connect($sql, []);
    }

    /**
     * @param array<string, mixed> $parameters
     *
     * @throws InvalidArgumentException
     *
     * @return array<string, mixed>
     */
    private function extensionParameters(string $sql, array $parameters): array
    {
        if ($parameters === []) {
            return [];
        }

        $parameterText = new ParameterText($sql);
        $values = [];

        // @mago-expect analysis:mixed-assignment -- ParameterText refuses a value that has no text
        foreach ($parameters as $name => $value) {
            // @mago-expect analysis:impossible-type-comparison,impossible-condition -- PHP does not check the keys of the array
            if (is_int($name)) {
                throw ParameterText::withoutName();
            }

            $values[$name] = $parameterText->nativeOf($name, $value);
        }

        return $values;
    }

    private function failure(
        ClickHouse $connection,
        ClickHouseException $exception,
        string $sql,
        ?string $queryId,
    ): QueryException {
        if ($exception->getServerCode() === 0) {
            return QueryException::stoppedByExtension($exception->getMessage(), $sql, $queryId);
        }

        $this->idle[] = $connection;

        return QueryException::refusedByServer($exception->getServerCode(), $exception->getMessage(), $sql, $queryId);
    }

    /**
     * @return array<string, int|string>
     */
    private function readSettings(): array
    {
        return ['readonly' => 2] + array_diff_key(CurlTransport::VALUE_SETTINGS, $this->parameters->settings());
    }

    private function resultWithoutColumnTypes(string $keyword): InvalidArgumentException
    {
        return new InvalidArgumentException(sprintf(
            'The clickhouse extension cannot read the result of the statement %s: its native protocol gives no column types for it. Read the same from a system table with SELECT (for example system.tables or system.columns), or %s',
            $keyword,
            self::HTTP_ADVICE,
        ));
    }

    /**
     * @param array<string, mixed> $extensionParameters
     *
     * @throws InvalidArgumentException
     * @throws QueryException
     */
    private function resultWithoutDescribe(string $sql, array $extensionParameters, string $keyword): Result
    {
        $queryId = bin2hex(random_bytes(16));
        $connection = $this->connection($sql);

        try {
            $rows = $connection->select($sql, $extensionParameters, self::fetchMode(), $queryId, $this->readSettings());
        } catch (ClickHouseException $exception) {
            throw $this->failure($connection, $exception, $sql, $queryId);
        }

        $this->idle[] = $connection;

        if ($rows !== [] && !in_array($keyword, self::STATEMENTS_OF_TEXT_COLUMNS, true)) {
            throw $this->resultWithoutColumnTypes($keyword);
        }

        foreach ($rows as $row) {
            if (!array_all($row, static fn(mixed $value): bool => is_string($value))) {
                throw $this->resultWithoutColumnTypes($keyword);
            }
        }

        return new Result(
            array_map(static fn(string $name): array => [
                'name' => $name,
                'type' => 'String',
            ], array_keys($rows[0] ?? [])),
            (static fn(): Generator => yield from $rows)(),
            $queryId,
        );
    }

    /**
     * @param array<string, mixed> $extensionParameters
     *
     * @throws QueryException
     *
     * @return Generator<int, array<string, mixed>>
     */
    private function rows(
        string $sql,
        array $extensionParameters,
        ExtensionResultCaster $caster,
        string $queryId,
    ): Generator {
        $connection = $this->connection($sql);
        $stopped = false;
        $reusable = true;
        $readSettings = $this->readSettings();
        /** @var list<array<string, mixed>> $block */
        $block = [];
        $fiber = new Fiber(static function () use (
            $readSettings,
            $connection,
            $sql,
            $extensionParameters,
            $queryId,
            &$stopped,
            &$block,
        ): void {
            $connection->selectStreamCallback(
                $sql,
                static function (array $row) use (&$stopped, &$block): bool {
                    $block[] = $row;

                    if (count($block) === self::ROWS_PER_FIBER_SWITCH) {
                        Fiber::suspend();
                    }

                    return !$stopped;
                },
                $extensionParameters,
                $queryId,
                $readSettings,
                self::fetchMode(),
            );
        });

        $delivered = 0;
        $failure = null;

        try {
            try {
                $fiber->start();
            } catch (ClickHouseException $failure) {
            }

            while (true) {
                $rows = $block;
                $block = [];

                foreach ($caster->castBlock($rows) as $row) {
                    yield $row;
                    $delivered++;
                }

                if ($failure !== null) {
                    $reusable = false;

                    throw match (true) {
                        $delivered === 0 => $this->failure($connection, $failure, $sql, $queryId),
                        $failure->getServerCode() === 0 => QueryException::cutByExtension(
                            $failure->getMessage(),
                            $delivered,
                            $sql,
                            $queryId,
                        ),
                        default => QueryException::stopped(
                            sprintf('Code: %d. %s', $failure->getServerCode(), $failure->getMessage()),
                            $delivered,
                            $sql,
                            $queryId,
                        ),
                    };
                }

                if ($fiber->isTerminated()) {
                    break;
                }

                try {
                    $fiber->resume();
                } catch (ClickHouseException $failure) {
                }
            }
        } finally {
            if ($fiber->isSuspended()) {
                $stopped = true;
                $fiber->resume();
            }

            if ($reusable) {
                $this->idle[] = $connection;
            }
        }
    }
}
