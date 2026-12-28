<?php

declare(strict_types=1);

namespace Flow\PostgreSql\Client\Infrastructure\PgSql;

use Flow\PostgreSql\AST\Transformers\ExplainConfig;
use Flow\PostgreSql\AST\Transformers\ExplainModifier;
use Flow\PostgreSql\Client\Client;
use Flow\PostgreSql\Client\ConnectionParameters;
use Flow\PostgreSql\Client\Context as ClientContext;
use Flow\PostgreSql\Client\ConvertedParameters;
use Flow\PostgreSql\Client\Cursor;
use Flow\PostgreSql\Client\DescribeQuery;
use Flow\PostgreSql\Client\Exception\ConnectionException;
use Flow\PostgreSql\Client\Exception\NoResultException;
use Flow\PostgreSql\Client\Exception\QueryException;
use Flow\PostgreSql\Client\Exception\ResultException;
use Flow\PostgreSql\Client\Exception\TooManyRowsException;
use Flow\PostgreSql\Client\Exception\TransactionException;
use Flow\PostgreSql\Client\Exception\ValueConversionException;
use Flow\PostgreSql\Client\Notification;
use Flow\PostgreSql\Client\Query;
use Flow\PostgreSql\Client\RowMapper;
use Flow\PostgreSql\Client\RowMapper\Context;
use Flow\PostgreSql\Client\TransactionContext;
use Flow\PostgreSql\Client\TypedValue;
use Flow\PostgreSql\Client\Types\ResultCaster;
use Flow\PostgreSql\Client\Types\ValueConverters;
use Flow\PostgreSql\Client\Types\ValueType;
use Flow\PostgreSql\Explain\ExplainParser;
use Flow\PostgreSql\Explain\Plan\Plan;
use Flow\PostgreSql\Parser;
use Flow\PostgreSql\QueryBuilder\Schema\ColumnType;
use Flow\PostgreSql\QueryBuilder\Sql;
use Generator;
use InvalidArgumentException;
use PgSql\Connection;
use PgSql\Result;
use Throwable;

use function array_fill;
use function array_filter;
use function array_key_exists;
use function array_map;
use function array_values;
use function bin2hex;
use function count;
use function error_clear_last;
use function error_get_last;
use function extension_loaded;
use function Flow\PostgreSql\DSL\begin;
use function Flow\PostgreSql\DSL\col;
use function Flow\PostgreSql\DSL\column_type_from_string;
use function Flow\PostgreSql\DSL\commit;
use function Flow\PostgreSql\DSL\eq;
use function Flow\PostgreSql\DSL\in_;
use function Flow\PostgreSql\DSL\listen;
use function Flow\PostgreSql\DSL\literal;
use function Flow\PostgreSql\DSL\lt;
use function Flow\PostgreSql\DSL\or_;
use function Flow\PostgreSql\DSL\release_savepoint;
use function Flow\PostgreSql\DSL\rollback;
use function Flow\PostgreSql\DSL\savepoint;
use function Flow\PostgreSql\DSL\select;
use function Flow\PostgreSql\DSL\table;
use function Flow\PostgreSql\DSL\unlisten;
use function Flow\Types\DSL\type_array;
use function Flow\Types\DSL\type_boolean;
use function Flow\Types\DSL\type_float;
use function Flow\Types\DSL\type_integer;
use function Flow\Types\DSL\type_string;
use function Flow\Types\DSL\type_union;
use function function_exists;
use function hrtime;
use function intdiv;
use function is_array;
use function is_int;
use function is_string;
use function pg_affected_rows;
use function pg_close;
use function pg_connect;
use function pg_connection_status;
use function pg_consume_input;
use function pg_fetch_all;
use function pg_fetch_assoc;
use function pg_fetch_result;
use function pg_field_type;
use function pg_free_result;
use function pg_get_notify;
use function pg_get_result;
use function pg_last_error;
use function pg_num_rows;
use function pg_query;
use function pg_result_status;
use function pg_send_query_params;
use function pg_socket;
use function pg_transaction_status;
use function random_bytes;
use function sprintf;
use function str_contains;
use function stream_select;

use const PGSQL_ASSOC;
use const PGSQL_CONNECT_FORCE_NEW;
use const PGSQL_CONNECTION_OK;
use const PGSQL_COPY_IN;
use const PGSQL_COPY_OUT;
use const PGSQL_FATAL_ERROR;
use const PGSQL_NONFATAL_ERROR;
use const PGSQL_TRANSACTION_IDLE;

final class PgSqlClient implements Client
{
    private bool $autoCommit = true;

    /** @var array<string, true> */
    private array $listeningChannels = [];

    private ?PgSqlStream $openStream = null;

    private readonly ResultCaster $resultCaster;

    private readonly TransactionContext $transactionContext;

    private function __construct(
        private ?Connection $connection,
        private readonly ConnectionParameters $connectionParameters,
        private readonly ValueConverters $valueConverters,
        private readonly ClientContext $clientContext = new ClientContext(),
    ) {
        $this->resultCaster = new ResultCaster($this->valueConverters);
        $this->transactionContext = new TransactionContext();
    }

    /**
     * Connect using ConnectionParameters.
     */
    public static function connect(
        ConnectionParameters $params,
        ?ValueConverters $valueConverters = null,
        ?ClientContext $context = null,
    ): self {
        if (!extension_loaded('pgsql')) {
            throw ConnectionException::extensionNotLoaded('pgsql');
        }

        error_clear_last();
        $connection = @pg_connect($params->toString(), PGSQL_CONNECT_FORCE_NEW);

        if ($connection === false) {
            $error = error_get_last();

            throw ConnectionException::connectionFailed($error['message'] ?? 'Unknown error');
        }

        return new self(
            $connection,
            $params,
            $valueConverters ?? ValueConverters::create(),
            $context ?? new ClientContext(),
        );
    }

    public function beginTransaction(): void
    {
        $this->assertConnected();
        $this->assertNoOpenStream();

        $savepointName = $this->transactionContext->begin();

        if ($savepointName === null) {
            $this->executeTransactionCommandOrReset(begin(), TransactionException::beginFailed(...));
        } else {
            try {
                $this->executeTransactionCommand(
                    savepoint($savepointName),
                    static fn(string $error) => TransactionException::savepointFailed($savepointName, $error),
                );
            } catch (TransactionException $e) {
                // only this level failed; the outer transaction stays open for the caller to roll back
                $this->transactionContext->rollBack();

                throw $e;
            }
        }
    }

    public function close(): void
    {
        $this->cancelOpenStream();

        if ($this->connection !== null) {
            @pg_close($this->connection);
            $this->connection = null;
        }
    }

    public function commit(): void
    {
        $this->assertConnected();
        $this->assertNoOpenStream();

        $savepointName = $this->transactionContext->commit();

        if ($savepointName === null) {
            $this->executeTransactionCommandOrReset(commit(), TransactionException::commitFailed(...));
        } else {
            $this->executeTransactionCommandOrReset(
                release_savepoint($savepointName),
                static fn(string $error) => TransactionException::releaseSavepointFailed($savepointName, $error),
            );
        }
    }

    public function converters(): ValueConverters
    {
        return $this->valueConverters;
    }

    public function cursor(Sql|string $sql, array $parameters = []): Cursor
    {
        $result = $this->query($sql, $parameters);

        return new PgSqlCursor($result, $this->buildContext($sql, $parameters), $this->resultCaster);
    }

    /**
     * @return list<array{name: string, type: ColumnType}>
     */
    public function describe(Sql|string $sql, array $parameters = []): array
    {
        $describe = new DescribeQuery();

        try {
            $result = $this->query($describe->of($sql), array_fill(0, count($parameters), null));
        } catch (QueryException $e) {
            throw QueryException::executionFailed(
                $sql instanceof Sql ? $sql->toSql() : $sql,
                $describe->errorIn($sql, $e->error()),
            );
        }

        try {
            return array_map(static fn(array $column): array => [
                'name' => $column['name'],
                'type' => column_type_from_string($column['type']),
            ], new ResultColumns()->of($result));
        } finally {
            pg_free_result($result);
        }
    }

    public function execute(Sql|string $sql, array|ConvertedParameters $parameters = []): int
    {
        if ($parameters instanceof ConvertedParameters) {
            $this->assertConnected();

            $result = $this->send($sql instanceof Sql ? $sql->toSql() : $sql, $parameters->values);
        } else {
            $result = $this->query($sql, $parameters);
        }

        $affected = pg_affected_rows($result);
        pg_free_result($result);

        return $affected;
    }

    public function explain(Sql|string $sql, array $parameters = [], ?ExplainConfig $config = null): Plan
    {
        $config ??= ExplainConfig::forAnalysis();
        $query = $sql instanceof Sql ? $sql->toSql() : $sql;

        $parsed = new Parser()->parse($query);
        $parsed->traverse(new ExplainModifier($config));
        $explainQuery = $parsed->deparse();

        if (!$config->analyze) {
            return new ExplainParser()->parse($this->fetchScalarString($explainQuery, $parameters));
        }

        $this->beginTransaction();

        try {
            return new ExplainParser()->parse($this->fetchScalarString($explainQuery, $parameters));
        } finally {
            $this->rollBack();
        }
    }

    public function fetch(Sql|string $sql, array $parameters = []): ?array
    {
        $result = $this->query($sql, $parameters);
        $row = pg_fetch_assoc($result);

        if ($row === false) {
            pg_free_result($result);

            return null;
        }

        $converted = ConvertingColumns::of($result, $this->resultCaster)->convert($row);
        pg_free_result($result);

        return $converted;
    }

    public function fetchAll(Sql|string $sql, array $parameters = []): array
    {
        $result = $this->query($sql, $parameters);
        $rows = pg_fetch_all($result) ?: [];
        $columns = ConvertingColumns::of($result, $this->resultCaster);
        $converted = [];

        foreach ($rows as $row) {
            $converted[] = $columns->convert($row);
        }

        $rows = $converted;

        pg_free_result($result);

        return $rows;
    }

    public function fetchAllInto(RowMapper $mapper, Sql|string $sql, array $parameters = []): array
    {
        $context = $this->buildContext($sql, $parameters);

        $mapped = [];

        foreach ($this->fetchAll($sql, $parameters) as $row) {
            $mapped[] = $mapper->map($row, $context);
        }

        return $mapped;
    }

    public function fetchInto(RowMapper $mapper, Sql|string $sql, array $parameters = []): mixed
    {
        $row = $this->fetch($sql, $parameters);

        if ($row === null) {
            return null;
        }

        return $mapper->map($row, $this->buildContext($sql, $parameters));
    }

    public function fetchOne(Sql|string $sql, array $parameters = []): ?array
    {
        $result = $this->query($sql, $parameters);
        $count = pg_num_rows($result);

        if ($count === 0) {
            pg_free_result($result);

            return null;
        }

        if ($count > 1) {
            pg_free_result($result);

            throw new TooManyRowsException($count);
        }

        $row = pg_fetch_assoc($result);

        if ($row === false) {
            pg_free_result($result);

            return null;
        }

        $converted = ConvertingColumns::of($result, $this->resultCaster)->convert($row);
        pg_free_result($result);

        return $converted;
    }

    public function fetchOneInto(RowMapper $mapper, Sql|string $sql, array $parameters = []): mixed
    {
        $row = $this->fetchOne($sql, $parameters);

        if ($row === null) {
            return null;
        }

        return $mapper->map($row, $this->buildContext($sql, $parameters));
    }

    public function fetchScalar(Sql|string $sql, array $parameters = []): mixed
    {
        $result = $this->query($sql, $parameters);

        if (pg_num_rows($result) === 0) {
            pg_free_result($result);

            return null;
        }

        $value = pg_fetch_result($result, 0, 0);

        if (!is_string($value)) {
            pg_free_result($result);

            return null;
        }

        $typeName = pg_field_type($result, 0);
        pg_free_result($result);

        return $this->resultCaster->cast($value, $typeName);
    }

    public function fetchScalarBool(Sql|string $sql, array $parameters = []): bool
    {
        return type_boolean()->assert($this->fetchScalar($sql, $parameters));
    }

    public function fetchScalarFloat(Sql|string $sql, array $parameters = []): float
    {
        return type_float()->assert($this->fetchScalar($sql, $parameters));
    }

    public function fetchScalarInt(Sql|string $sql, array $parameters = []): int
    {
        return type_integer()->assert($this->fetchScalar($sql, $parameters));
    }

    public function fetchScalarString(Sql|string $sql, array $parameters = []): string
    {
        return type_string()->assert($this->fetchScalar($sql, $parameters));
    }

    public function fetchSingle(Sql|string $sql, array $parameters = []): array
    {
        $row = $this->fetchOne($sql, $parameters);

        if ($row === null) {
            throw new NoResultException();
        }

        return $row;
    }

    public function fetchSingleInto(RowMapper $mapper, Sql|string $sql, array $parameters = []): mixed
    {
        return $mapper->map($this->fetchSingle($sql, $parameters), $this->buildContext($sql, $parameters));
    }

    public function getTransactionNestingLevel(): int
    {
        return $this->transactionContext->getNestingLevel();
    }

    public function isAutoCommit(): bool
    {
        return $this->autoCommit;
    }

    public function isConnected(): bool
    {
        return $this->connection !== null && pg_connection_status($this->connection) === PGSQL_CONNECTION_OK;
    }

    public function lastInsertId(string $sequenceName): int|string
    {
        try {
            return type_union(type_integer(), type_string())->assert(
                $this->fetchScalar('SELECT currval($1)', [$sequenceName]) ?? throw ResultException::sequenceNotUsed(
                    $sequenceName,
                ),
            );
        } catch (QueryException $e) {
            if (str_contains($e->getMessage(), 'is not yet defined in this session')) {
                throw ResultException::sequenceNotUsed($sequenceName);
            }

            throw $e;
        }
    }

    public function listen(string $channel): void
    {
        if (array_key_exists($channel, $this->listeningChannels)) {
            return;
        }

        $this->execute(listen($channel));
        $this->listeningChannels[$channel] = true;
    }

    public function parameters(): ConnectionParameters
    {
        return $this->connectionParameters;
    }

    public function rollBack(): void
    {
        $this->assertConnected();
        $this->cancelOpenStream();

        $savepointName = $this->transactionContext->rollBack();

        if ($savepointName === null) {
            $this->executeTransactionCommandOrReset(rollback(), TransactionException::rollbackFailed(...));
        } else {
            $this->executeTransactionCommandOrReset(
                rollback()->toSavepoint($savepointName),
                static fn(string $error) => TransactionException::rollbackToSavepointFailed($savepointName, $error),
            );
        }
    }

    public function setAutoCommit(bool $autoCommit): void
    {
        $this->assertNoOpenStream();

        if ($this->autoCommit === $autoCommit) {
            return;
        }

        $this->autoCommit = $autoCommit;

        if (!$autoCommit && $this->transactionContext->getNestingLevel() === 0) {
            $this->beginTransaction();
        }

        if ($autoCommit && $this->transactionContext->getNestingLevel() === 1) {
            $this->commit();
        }
    }

    /**
     * @return Generator<int, array<string, mixed>, mixed, void>
     */
    public function stream(Sql|string $sql, array $parameters = []): Generator
    {
        $this->assertConnected();
        $this->assertNoOpenStream();

        if (!function_exists('pg_set_chunked_rows_size')) {
            throw ConnectionException::streamingUnavailable();
        }

        $typeNames = $this->streamedTypeNames();

        /** @var Connection $connection */
        $connection = $this->connection;
        $savepoint = pg_transaction_status($connection) === PGSQL_TRANSACTION_IDLE
            ? null
            : 'flow_stream_' . bin2hex(random_bytes(8));

        if ($savepoint !== null) {
            $this->executeTransactionCommand(
                savepoint($savepoint),
                static fn(string $error) => TransactionException::savepointFailed($savepoint, $error),
            );
        }

        $stream = new PgSqlStream(
            $connection,
            $sql instanceof Sql ? $sql->toSql() : $sql,
            $this->convertParameters($parameters),
            $typeNames,
            $this->resultCaster,
        );
        $this->openStream = $stream;

        try {
            yield from $stream->rows();
        } finally {
            // rollBack() and close() take the stream over: they cancel it, and the rollback removed the savepoint
            if ($this->openStream === $stream) {
                $stream->cancel();
                $this->openStream = null;

                if ($savepoint !== null) {
                    if (!$stream->completed()) {
                        $this->executeTransactionCommand(
                            rollback()->toSavepoint($savepoint),
                            static fn(string $error) => TransactionException::rollbackToSavepointFailed(
                                $savepoint,
                                $error,
                            ),
                        );
                    }

                    $this->executeTransactionCommand(
                        release_savepoint($savepoint),
                        static fn(string $error) => TransactionException::releaseSavepointFailed($savepoint, $error),
                    );
                }
            }
        }

        // close() during the stream: rows() returned at its next chunk
        if ($this->connection === null) {
            throw ConnectionException::notConnected();
        }
    }

    public function transaction(callable $callback): mixed
    {
        $this->beginTransaction();

        try {
            $returnValue = $callback($this);
            $this->commit();

            return $returnValue;
        } catch (Throwable $e) {
            $this->rollBack();

            throw $e;
        }
    }

    public function unlisten(string $channel): void
    {
        if (!array_key_exists($channel, $this->listeningChannels)) {
            return;
        }

        $this->execute(unlisten($channel));
        unset($this->listeningChannels[$channel]);
    }

    public function wait(int $milliseconds): ?Notification
    {
        if ($milliseconds < 0) {
            throw new InvalidArgumentException(sprintf('Timeout must be non-negative, got %d', $milliseconds));
        }

        $this->assertConnected();
        $this->assertNoOpenStream();

        /** @var Connection $connection */
        $connection = $this->connection;

        $immediate = self::tryGetNotify($connection);

        if ($immediate !== null) {
            return self::notificationFromRaw($immediate);
        }

        if ($milliseconds === 0) {
            return null;
        }

        $socket = @pg_socket($connection);

        if ($socket === false) {
            throw ConnectionException::notificationWaitFailed('pg_socket() failed to return connection socket');
        }

        $deadlineNs = hrtime(true) + ($milliseconds * 1_000_000);

        while (true) {
            $remainingNs = $deadlineNs - hrtime(true);

            if ($remainingNs <= 0) {
                return null;
            }

            $read = [$socket];
            $write = null;
            $except = null;
            $selected = @stream_select(
                $read,
                $write,
                $except,
                (int) intdiv((int) $remainingNs, 1_000_000_000),
                (int) intdiv((int) $remainingNs % 1_000_000_000, 1000),
            );

            if ($selected === false) {
                $lastError = error_get_last();

                throw ConnectionException::notificationWaitFailed(
                    'stream_select() failed: ' . ($lastError['message'] ?? 'unknown error'),
                );
            }

            if ($selected === 0) {
                return null;
            }

            if (!@pg_consume_input($connection)) {
                throw ConnectionException::notificationWaitFailed(
                    'pg_consume_input() failed: ' . pg_last_error($connection),
                );
            }

            $raw = self::tryGetNotify($connection);

            if ($raw !== null) {
                return self::notificationFromRaw($raw);
            }
        }
    }

    private function assertConnected(): void
    {
        if (!$this->isConnected()) {
            throw ConnectionException::notConnected();
        }
    }

    private function assertNoOpenStream(): void
    {
        if ($this->openStream !== null) {
            throw ConnectionException::streamOpen($this->openStream->query);
        }
    }

    /**
     * @param list<mixed> $parameters
     */
    private function buildContext(Sql|string $sql, array $parameters): Context
    {
        return new Context(query: new Query($sql, $parameters), client: $this, clientContext: $this->clientContext);
    }

    private function cancelOpenStream(): void
    {
        $this->openStream?->cancel();
        $this->openStream = null;
    }

    /**
     * @param list<mixed> $parameters
     *
     * @return array<int, null|string>
     */
    private function convertParameters(array $parameters): array
    {
        return array_values(array_map($this->convertParameter(...), $parameters));
    }

    private function convertParameter(mixed $value): ?string
    {
        if ($value === null) {
            return null;
        }

        if ($value instanceof TypedValue) {
            return $this->valueConverters->forValueType($value->targetType)->toDatabase($value->value);
        }

        if (is_array($value)) {
            throw ValueConversionException::ambiguousArrayType();
        }

        return $this->valueConverters->forValueType(ValueType::TEXT)->toDatabase($value);
    }

    /**
     * @param array<array-key, mixed> $row
     * @param array<string, string> $columns the result's converting columns, from convertingColumns()
     *
     * @return array<string, mixed>
     */
    /**
     * By name, last wins, as pg_fetch_all() collapses duplicate output names.
     *
     * @return array<string, string>
     */
    /**
     * @param callable(string): TransactionException $exceptionFactory
     */
    private function executeTransactionCommand(Sql $query, callable $exceptionFactory): void
    {
        $this->assertNoOpenStream();

        /** @var Connection $connection */
        $connection = $this->connection;

        $result = @pg_query($connection, $query->toSql());

        if ($result === false) {
            throw $exceptionFactory(pg_last_error($connection) ?: 'Unknown error');
        }

        pg_free_result($result);
    }

    /**
     * @param callable(string): TransactionException $exceptionFactory
     */
    private function executeTransactionCommandOrReset(Sql $query, callable $exceptionFactory): void
    {
        try {
            $this->executeTransactionCommand($query, $exceptionFactory);
        } catch (TransactionException $e) {
            $this->transactionContext->reset();

            throw $e;
        }
    }

    /**
     * @param list<mixed> $parameters
     */
    private function query(Sql|string $sql, array $parameters): Result
    {
        $this->assertConnected();

        return $this->send($sql instanceof Sql ? $sql->toSql() : $sql, $this->convertParameters($parameters));
    }

    /**
     * @param array<int, null|string> $convertedParams
     */
    private function send(string $query, array $convertedParams): Result
    {
        $this->assertNoOpenStream();

        /** @var Connection $connection */
        $connection = $this->connection;

        $results = new PgSqlResults($connection);
        $success = @pg_send_query_params($connection, $query, $convertedParams);

        if ($success === false) {
            throw QueryException::executionFailed($query, $results->error(null));
        }

        $result = pg_get_result($connection);

        if ($result === false) {
            throw QueryException::executionFailed($query, $results->error(null));
        }

        $status = pg_result_status($result);

        if ($status === PGSQL_COPY_OUT || $status === PGSQL_COPY_IN) {
            pg_free_result($result);
            $results->endCopy($status);

            throw QueryException::copyNotSupported($query);
        }

        $results->drain();

        if ($status === PGSQL_FATAL_ERROR || $status === PGSQL_NONFATAL_ERROR) {
            $error = $results->error($result);
            pg_free_result($result);

            throw QueryException::executionFailed($query, $error);
        }

        return $result;
    }

    /**
     * @param array<int, string> $types oid => type name, from streamedTypeNames()
     *
     * @return array<string, string> by name, last wins, like convertingColumns()
     */
    /**
     * @return array<int, string> oid => type name, only the types ResultCaster converts
     */
    private function streamedTypeNames(): array
    {
        $types = [];
        $streamed = [eq(col('typcategory'), literal('A')), lt(col('oid'), literal(16384))];
        $readerTypeNames = $this->valueConverters->readerTypeNames();

        if ($readerTypeNames !== []) {
            $streamed[] = in_(col('typname'), array_map(literal(...), $readerTypeNames));
        }

        foreach ($this->fetchAll(
            select(col('oid'), col('typname'))->from(table('pg_type', 'pg_catalog'))->where(or_(...$streamed)),
        ) as $type) {
            $types[(int) $type['oid']] = (string) $type['typname'];
        }

        return array_filter($types, $this->resultCaster->converts(...));
    }

    /**
     * @return null|array<array-key, mixed>
     */
    private static function tryGetNotify(Connection $connection): ?array
    {
        $result = type_union(type_array(), type_boolean())->assert(@pg_get_notify($connection, PGSQL_ASSOC));

        return is_array($result) ? $result : null;
    }

    /**
     * @param array<array-key, mixed> $raw
     */
    private static function notificationFromRaw(array $raw): Notification
    {
        if (
            !is_string($raw['message'] ?? null)
            || !is_string($raw['payload'] ?? null)
            || !is_int($raw['pid'] ?? null)
        ) {
            throw ConnectionException::notificationWaitFailed('Malformed notification payload from pg_get_notify()');
        }

        return new Notification($raw['message'], $raw['payload'], $raw['pid']);
    }
}
