<?php

declare(strict_types=1);

namespace Flow\Bridge\Symfony\ClickHouseBundle\Profiler;

use Closure;
use Flow\ClickHouse\Client\ConnectionParameters;
use Flow\ClickHouse\Client\QuerySummary;
use Flow\ClickHouse\Client\Result;
use Flow\ClickHouse\Client\Transport;
use Flow\ClickHouse\Exception\QueryException;
use Flow\ClickHouse\Sql\Identifier;
use Generator;
use InvalidArgumentException;
use Throwable;

use function array_key_exists;
use function array_map;
use function debug_backtrace;
use function hrtime;
use function implode;
use function str_starts_with;

use const DEBUG_BACKTRACE_IGNORE_ARGS;

/**
 * @import-type Parameter from Transport
 */
final readonly class RecordingTransport implements Transport
{
    public function __construct(
        private Transport $transport,
        private QueryRecorder $recorder,
        private string $connection,
    ) {}

    public function describe(string $sql, array $parameters = []): array
    {
        return $this->recorded($sql, $parameters, fn(): array => $this->transport->describe($sql, $parameters));
    }

    public function execute(string $sql, array $parameters = []): QuerySummary
    {
        return $this->recorded($sql, $parameters, fn(): QuerySummary => $this->transport->execute($sql, $parameters));
    }

    public function insert(string $table, array $columns, iterable $rows): QuerySummary
    {
        return $this->recorded(
            self::insertStatement($table, $columns),
            [],
            fn(): QuerySummary => $this->transport->insert($table, $columns, $rows),
        );
    }

    public function isConnected(): bool
    {
        return $this->transport->isConnected();
    }

    public function parameters(): ConnectionParameters
    {
        return $this->transport->parameters();
    }

    public function stream(string $sql, array $parameters = [], array $columns = []): Result
    {
        // the generator can end in another place
        $caller = $this->caller();
        $startedAt = (int) hrtime(true);

        try {
            $result = $this->transport->stream($sql, $parameters, $columns);
        } catch (Throwable $e) {
            $this->add($sql, $parameters, self::elapsedMs($startedAt), null, $e, $caller);

            throw $e;
        }

        $rows = $this->rows($result->rows, $sql, $parameters, self::elapsedMs($startedAt), $caller);

        // valid() starts the generator: without it, an unread result is never recorded
        if ($rows->valid()) {
            return new Result($result->columns, $rows, $result->queryId);
        }

        // PHP refuses to iterate a finished generator
        return new Result($result->columns, (static fn(): Generator => yield from [])(), $result->queryId);
    }

    /**
     * @param array<string, Parameter> $parameters
     */
    private function add(
        string $sql,
        array $parameters,
        float $durationMs,
        ?int $rowCount,
        ?Throwable $error,
        ?string $caller,
    ): void {
        $this->recorder->add(
            new RecordedQuery(
                $sql,
                $parameters,
                $durationMs,
                $error === null ? $rowCount : null,
                $error !== null,
                $error === null ? null : $this->errorText($error),
                $this->connection,
                $caller,
            ),
        );
    }

    private function caller(): ?string
    {
        $caller = null;

        /** @var array{class?: string, file?: string, line?: int} $frame */
        foreach (debug_backtrace(DEBUG_BACKTRACE_IGNORE_ARGS, 20) as $frame) {
            $class = $frame['class'] ?? '';

            if (!str_starts_with($class, 'Flow\\ClickHouse\\') && !str_starts_with($class, __NAMESPACE__ . '\\')) {
                return $caller;
            }

            if (array_key_exists('file', $frame)) {
                $caller = $frame['file'] . ':' . ($frame['line'] ?? 0);
            }
        }

        return $caller;
    }

    private static function elapsedMs(int $startedAt): float
    {
        return ((int) hrtime(true) - $startedAt) / 1_000_000;
    }

    private function errorText(Throwable $error): string
    {
        // the message can quote a parameter value
        return match (true) {
            $this->recorder->includeParameters => $error->getMessage(),
            $error instanceof QueryException && $error->getCode() !== 0 => $error::class
                . ' (code '
                . $error->getCode()
                . ')',
            default => $error::class,
        };
    }

    /**
     * @param list<string> $columns
     */
    private static function insertStatement(string $table, array $columns): string
    {
        try {
            $tableName = Identifier::table($table);
            $names = array_map(static fn(string $column): string => Identifier::column($column, $table), $columns);
        } catch (InvalidArgumentException) {
            // the transport refuses the name, and its error must come out
            $tableName = $table;
            $names = $columns;
        }

        return 'INSERT INTO ' . $tableName . ' (' . implode(', ', $names) . ')';
    }

    /**
     * @template T of list<array{name: string, type: string}>|QuerySummary
     *
     * @param array<string, Parameter> $parameters
     * @param Closure(): T $request
     *
     * @return T
     */
    private function recorded(string $sql, array $parameters, Closure $request): array|QuerySummary
    {
        $caller = $this->caller();
        $startedAt = (int) hrtime(true);

        try {
            $answer = $request();
        } catch (Throwable $e) {
            $this->add($sql, $parameters, self::elapsedMs($startedAt), null, $e, $caller);

            throw $e;
        }

        $this->add(
            $sql,
            $parameters,
            self::elapsedMs($startedAt),
            $answer instanceof QuerySummary ? $answer->writtenRows : null,
            null,
            $caller,
        );

        return $answer;
    }

    /**
     * @param Generator<int, array<string, mixed>> $rows
     * @param array<string, Parameter> $parameters
     *
     * @return Generator<int, array<string, mixed>>
     */
    private function rows(
        Generator $rows,
        string $sql,
        array $parameters,
        float $durationMs,
        ?string $caller,
    ): Generator {
        $rowCount = 0;
        $error = null;
        $startedAt = (int) hrtime(true);

        try {
            foreach ($rows as $position => $row) {
                $durationMs += self::elapsedMs($startedAt);
                $rowCount++;

                yield $position => $row;

                // the time of the consumer does not count
                $startedAt = (int) hrtime(true);
            }

            $durationMs += self::elapsedMs($startedAt);
        } catch (Throwable $e) {
            $durationMs += self::elapsedMs($startedAt);
            $error = $e;

            throw $e;
        } finally {
            $this->add($sql, $parameters, $durationMs, $rowCount, $error, $caller);
        }
    }
}
