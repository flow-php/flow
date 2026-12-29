<?php

declare(strict_types=1);

namespace Flow\ETL\Adapter\PostgreSql\Tests\Double;

use Flow\PostgreSql\AST\Transformers\ExplainConfig;
use Flow\PostgreSql\Client\Client;
use Flow\PostgreSql\Client\ConnectionParameters;
use Flow\PostgreSql\Client\ConvertedParameters;
use Flow\PostgreSql\Client\Cursor;
use Flow\PostgreSql\Client\Exception\QueryException;
use Flow\PostgreSql\Client\Notification;
use Flow\PostgreSql\Client\RowMapper;
use Flow\PostgreSql\Client\Types\ValueConverters;
use Flow\PostgreSql\Explain\Plan\Cost;
use Flow\PostgreSql\Explain\Plan\Plan;
use Flow\PostgreSql\Explain\Plan\PlanNode;
use Flow\PostgreSql\Explain\Plan\PlanNodeType;
use Flow\PostgreSql\QueryBuilder\Schema\ColumnType;
use Flow\PostgreSql\QueryBuilder\Sql;
use Generator;
use RuntimeException;
use Throwable;

use function array_filter;
use function array_key_exists;
use function array_shift;
use function array_values;
use function count;

/**
 * Answers from what the test seeds, records every call it receives, and refuses everything the extractors and
 * the loader never reach.
 */
final class SpyClient implements Client
{
    /** @var list<string> */
    public array $calls = [];

    /** @var list<array{sql: string, parameters: list<mixed>}> */
    public array $cursorQueries = [];

    /** @var list<list<mixed>> */
    public array $executedParameters = [];

    /** @var list<array{name: string, type: ColumnType}> */
    private array $describeAnswer = [];

    /** @var list<array<string, mixed>> */
    private array $fetchAllAnswer = [];

    private ?Throwable $describeFailure = null;

    /** @var list<Cursor> */
    private array $cursors = [];

    /** @var list<array{sql: string, parameters: list<mixed>}> */
    public array $streamQueries = [];

    /** @var list<list<array<string, mixed>>> */
    private array $streamedRows = [];

    /** @var list<list<mixed>> */
    public array $describeParameters = [];

    /** @var list<array{sql: string, parameters: list<mixed>}> */
    public array $fetchOneQueries = [];

    /** @var null|array<string, mixed> */
    private ?array $nullKeyRow = null;

    private int $scalarIntAnswer = 0;

    private int $explainAnswer = 0;

    /** @var list<array{sql: string, parameters: list<mixed>, config: null|ExplainConfig}> */
    public array $explained = [];

    /** @var array<int, Throwable> */
    private array $executeFailures = [];

    private ?Throwable $rollBackFailure = null;

    private readonly ValueConverters $converters;

    public function __construct(
        private int $transactionNestingLevel = 0,
        ?ValueConverters $converters = null,
    ) {
        $this->converters = $converters ?? ValueConverters::create();
    }

    public function callsTo(string $method): int
    {
        return count(array_filter($this->calls, static fn(string $call): bool => $call === $method));
    }

    /**
     * The $call-th execute(), counting from 1, throws $failure.
     */
    public function willFailExecute(int $call, Throwable $failure): self
    {
        $this->executeFailures[$call] = $failure;

        return $this;
    }

    public function willFailRollBack(Throwable $failure): self
    {
        $this->rollBackFailure = $failure;

        return $this;
    }

    /**
     * explain() answers with a root plan node estimating $rows.
     */
    public function willExplain(int $rows): self
    {
        $this->explainAnswer = $rows;

        return $this;
    }

    public function willCountTotal(int $total): self
    {
        $this->scalarIntAnswer = $total;

        return $this;
    }

    /**
     * @param list<array{name: string, type: ColumnType}> $columns
     */
    public function willDescribe(array $columns): self
    {
        $this->describeAnswer = $columns;

        return $this;
    }

    /**
     * @param array<string, string> $columnTypes column name => type name
     */
    public function willFindColumnTypes(array $columnTypes): self
    {
        foreach ($columnTypes as $column => $type) {
            $this->fetchAllAnswer[] = ['column_name' => $column, 'type_name' => $type];
        }

        return $this;
    }

    public function willThrowFromDescribe(Throwable $failure): self
    {
        $this->describeFailure = $failure;

        return $this;
    }

    public function willRefuseDescribe(QueryException $failure): self
    {
        $this->describeFailure = $failure;

        return $this;
    }

    public function willFindNullKey(): self
    {
        $this->nullKeyRow = ['?column?' => 1];

        return $this;
    }

    /**
     * @param list<array<string, mixed>> ...$rows one row list per stream() call
     */
    public function willStreamRows(array ...$rows): self
    {
        $this->streamedRows = array_values($rows);

        return $this;
    }

    public function willReturnCursors(Cursor ...$cursors): self
    {
        $this->cursors = array_values($cursors);

        return $this;
    }

    public function beginTransaction(): void
    {
        $this->calls[] = 'beginTransaction';
        $this->transactionNestingLevel++;
    }

    public function commit(): void
    {
        $this->calls[] = 'commit';
        $this->transactionNestingLevel--;
    }

    public function cursor(Sql|string $sql, array $parameters = []): Cursor
    {
        $this->calls[] = 'cursor';
        $this->cursorQueries[] = ['sql' => $sql instanceof Sql ? $sql->toSql() : $sql, 'parameters' => $parameters];

        if ($this->cursors === []) {
            throw new RuntimeException('SpyClient has no cursor left to hand out');
        }

        return array_shift($this->cursors);
    }

    /**
     * @return list<array{name: string, type: ColumnType}>
     */
    public function describe(Sql|string $sql, array $parameters = []): array
    {
        $this->calls[] = 'describe';
        $this->describeParameters[] = $parameters;

        if ($this->describeFailure !== null) {
            throw $this->describeFailure;
        }

        return $this->describeAnswer;
    }

    public function getTransactionNestingLevel(): int
    {
        return $this->transactionNestingLevel;
    }

    public function rollBack(): void
    {
        $this->calls[] = 'rollBack';
        $this->transactionNestingLevel--;

        if ($this->rollBackFailure !== null) {
            throw $this->rollBackFailure;
        }
    }

    public function close(): void
    {
        throw new RuntimeException('SpyClient does not implement ' . __FUNCTION__);
    }

    public function converters(): ValueConverters
    {
        return $this->converters;
    }

    public function execute(Sql|string $sql, array|ConvertedParameters $parameters = []): int
    {
        $this->calls[] = 'execute';
        $this->executedParameters[] = array_values(
            $parameters instanceof ConvertedParameters ? $parameters->values : $parameters,
        );

        $execution = $this->callsTo('execute');

        if (array_key_exists($execution, $this->executeFailures)) {
            throw $this->executeFailures[$execution];
        }

        return 0;
    }

    public function explain(Sql|string $sql, array $parameters = [], ?ExplainConfig $config = null): Plan
    {
        $this->calls[] = 'explain';
        $this->explained[] = [
            'sql' => $sql instanceof Sql ? $sql->toSql() : $sql,
            'parameters' => $parameters,
            'config' => $config,
        ];

        return new Plan(new PlanNode(PlanNodeType::SEQ_SCAN, new Cost(0.0, 10.0), $this->explainAnswer, 8));
    }

    public function fetch(Sql|string $sql, array $parameters = []): ?array
    {
        throw new RuntimeException('SpyClient does not implement ' . __FUNCTION__);
    }

    public function fetchAll(Sql|string $sql, array $parameters = []): array
    {
        $this->calls[] = 'fetchAll';

        return $this->fetchAllAnswer;
    }

    public function fetchAllInto(RowMapper $mapper, Sql|string $sql, array $parameters = []): array
    {
        throw new RuntimeException('SpyClient does not implement ' . __FUNCTION__);
    }

    public function fetchInto(RowMapper $mapper, Sql|string $sql, array $parameters = []): mixed
    {
        throw new RuntimeException('SpyClient does not implement ' . __FUNCTION__);
    }

    public function fetchOne(Sql|string $sql, array $parameters = []): ?array
    {
        $this->calls[] = 'fetchOne';
        $this->fetchOneQueries[] = ['sql' => $sql instanceof Sql ? $sql->toSql() : $sql, 'parameters' => $parameters];

        return $this->nullKeyRow;
    }

    public function fetchOneInto(RowMapper $mapper, Sql|string $sql, array $parameters = []): mixed
    {
        throw new RuntimeException('SpyClient does not implement ' . __FUNCTION__);
    }

    public function fetchScalar(Sql|string $sql, array $parameters = []): mixed
    {
        throw new RuntimeException('SpyClient does not implement ' . __FUNCTION__);
    }

    public function fetchScalarBool(Sql|string $sql, array $parameters = []): bool
    {
        throw new RuntimeException('SpyClient does not implement ' . __FUNCTION__);
    }

    public function fetchScalarFloat(Sql|string $sql, array $parameters = []): float
    {
        throw new RuntimeException('SpyClient does not implement ' . __FUNCTION__);
    }

    public function fetchScalarInt(Sql|string $sql, array $parameters = []): int
    {
        $this->calls[] = 'fetchScalarInt';

        return $this->scalarIntAnswer;
    }

    public function fetchScalarString(Sql|string $sql, array $parameters = []): string
    {
        throw new RuntimeException('SpyClient does not implement ' . __FUNCTION__);
    }

    public function fetchSingle(Sql|string $sql, array $parameters = []): array
    {
        throw new RuntimeException('SpyClient does not implement ' . __FUNCTION__);
    }

    public function fetchSingleInto(RowMapper $mapper, Sql|string $sql, array $parameters = []): mixed
    {
        throw new RuntimeException('SpyClient does not implement ' . __FUNCTION__);
    }

    public function isAutoCommit(): bool
    {
        throw new RuntimeException('SpyClient does not implement ' . __FUNCTION__);
    }

    public function isConnected(): bool
    {
        throw new RuntimeException('SpyClient does not implement ' . __FUNCTION__);
    }

    public function lastInsertId(string $sequenceName): string|int
    {
        throw new RuntimeException('SpyClient does not implement ' . __FUNCTION__);
    }

    public function listen(string $channel): void
    {
        throw new RuntimeException('SpyClient does not implement ' . __FUNCTION__);
    }

    public function parameters(): ConnectionParameters
    {
        throw new RuntimeException('SpyClient does not implement ' . __FUNCTION__);
    }

    public function setAutoCommit(bool $autoCommit): void
    {
        throw new RuntimeException('SpyClient does not implement ' . __FUNCTION__);
    }

    /**
     * @return Generator<int, array<string, mixed>, mixed, void>
     */
    public function stream(Sql|string $sql, array $parameters = []): Generator
    {
        $this->calls[] = 'stream';
        $this->streamQueries[] = ['sql' => $sql instanceof Sql ? $sql->toSql() : $sql, 'parameters' => $parameters];

        if ($this->streamedRows === []) {
            throw new RuntimeException('SpyClient has no streamed rows left to hand out');
        }

        yield from array_shift($this->streamedRows);
    }

    public function transaction(callable $callback): mixed
    {
        throw new RuntimeException('SpyClient does not implement ' . __FUNCTION__);
    }

    public function unlisten(string $channel): void
    {
        throw new RuntimeException('SpyClient does not implement ' . __FUNCTION__);
    }

    public function wait(int $milliseconds): ?Notification
    {
        throw new RuntimeException('SpyClient does not implement ' . __FUNCTION__);
    }
}
