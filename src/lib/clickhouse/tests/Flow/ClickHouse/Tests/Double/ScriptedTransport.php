<?php

declare(strict_types=1);

namespace Flow\ClickHouse\Tests\Double;

use Closure;
use Flow\ClickHouse\Client\ConnectionParameters;
use Flow\ClickHouse\Client\QuerySummary;
use Flow\ClickHouse\Client\Result;
use Flow\ClickHouse\Client\Transport;
use LogicException;
use Throwable;

use function array_map;
use function array_shift;
use function array_values;
use function Flow\ClickHouse\DSL\clickhouse_connection_params;
use function Flow\Types\DSL\type_string;
use function is_array;
use function iterator_to_array;
use function str_replace;

/**
 * @import-type Parameter from Transport
 */
final class ScriptedTransport implements Transport
{
    /** @var list<string> */
    public array $calls = [];

    /** streams that ended before their last row was read */
    public int $destroyedStreams = 0;

    public bool $connected = true;

    /** @var list<array{table: string, columns: list<string>, rows: list<list<mixed>>}> */
    public array $inserts = [];

    /** @var list<array{sql: string, parameters: array<string, Parameter>}> */
    public array $queries = [];

    public int $readRows = 0;

    /** @var list<list<array{name: string, type: string}>> the columns given to each stream() */
    public array $streamColumns = [];

    /** @var list<(Closure(string): Result)|list<array{name: string, type: string}>|QuerySummary|Result|Throwable> */
    private array $answers = [];

    private readonly ConnectionParameters $parameters;

    public function __construct(?ConnectionParameters $parameters = null)
    {
        $this->parameters = $parameters ?? clickhouse_connection_params();
    }

    public function describe(string $sql, array $parameters = []): array
    {
        $this->calls[] = 'describe';
        $this->queries[] = ['sql' => $sql, 'parameters' => $parameters];
        $answer = array_shift($this->answers);

        return match (true) {
            is_array($answer) => $answer,
            $answer instanceof Throwable => throw $answer,
            default => throw new LogicException('The next scripted answer is not for describe().'),
        };
    }

    public function execute(string $sql, array $parameters = []): QuerySummary
    {
        $this->calls[] = 'execute';
        $this->queries[] = ['sql' => $sql, 'parameters' => $parameters];
        $answer = array_shift($this->answers);

        return match (true) {
            $answer instanceof QuerySummary => $answer,
            $answer instanceof Throwable => throw $answer,
            default => throw new LogicException('The next scripted answer is not for execute().'),
        };
    }

    public function insert(string $table, array $columns, iterable $rows): QuerySummary
    {
        $this->calls[] = 'insert';
        $this->inserts[] = [
            'table' => $table,
            'columns' => $columns,
            'rows' => iterator_to_array($rows, preserve_keys: false),
        ];
        $answer = array_shift($this->answers);

        return match (true) {
            $answer instanceof QuerySummary => $answer,
            $answer instanceof Throwable => throw $answer,
            default => throw new LogicException('The next scripted answer is not for insert().'),
        };
    }

    public function isConnected(): bool
    {
        return $this->connected;
    }

    public function parameters(): ConnectionParameters
    {
        return $this->parameters;
    }

    public function stream(string $sql, array $parameters = [], array $columns = []): Result
    {
        $this->calls[] = 'stream';
        $this->streamColumns[] = $columns;
        $this->queries[] = ['sql' => $sql, 'parameters' => $parameters];
        $answer = array_shift($this->answers);

        return match (true) {
            $answer instanceof Result => $answer,
            $answer instanceof Closure => $answer(type_string()->assert(
                $parameters['name'] ?? $parameters['table'] ?? null,
            )),
            $answer instanceof Throwable => throw $answer,
            default => throw new LogicException('The next scripted answer is not for stream().'),
        };
    }

    /**
     * @param list<array{name: string, type: string}> $columns
     */
    public function willDescribe(array $columns): self
    {
        $this->answers[] = $columns;

        return $this;
    }

    /**
     * @param int ...$rows one line of EXPLAIN ESTIMATE for each number of rows
     */
    public function willEstimate(int ...$rows): self
    {
        return $this->willStream(
            [
                ['name' => 'database', 'type' => 'String'],
                ['name' => 'table', 'type' => 'String'],
                ['name' => 'parts', 'type' => 'UInt64'],
                ['name' => 'rows', 'type' => 'UInt64'],
                ['name' => 'marks', 'type' => 'UInt64'],
            ],
            array_map(static fn(int $count): array => [
                'database' => 'flow',
                'table' => 't',
                'parts' => '1',
                'rows' => (string) $count,
                'marks' => '2',
            ], array_values($rows)),
        );
    }

    public function willRefuse(Throwable $error): self
    {
        $this->answers[] = $error;

        return $this;
    }

    /**
     * @param list<array{name: string, type: string}> $columns
     * @param list<array<string, mixed>> $rows
     * @param null|Throwable $error comes after the last row
     */
    public function willStream(array $columns, array $rows, ?Throwable $error = null, ?string $queryId = null): self
    {
        $this->answers[] = new Result(
            $columns,
            (function () use ($rows, $error) {
                $complete = false;

                try {
                    foreach ($rows as $row) {
                        $this->readRows++;

                        yield $row;
                    }

                    $complete = true;

                    if ($error !== null) {
                        throw $error;
                    }
                } finally {
                    if (!$complete) {
                        $this->destroyedStreams++;
                    }
                }
            })(),
            $queryId,
        );

        return $this;
    }

    /**
     * The answer has the name that the query asks for, because the comparator makes a random one.
     */
    public function willStreamFunction(string $expression): self
    {
        $this->answers[] = static fn(string $name): Result => new Result(
            [],
            (static function () use ($name, $expression) {
                yield ['name' => $name, 'create_query' => 'CREATE FUNCTION ' . $name . ' AS ' . $expression];
            })(),
        );

        return $this;
    }

    /**
     * @param list<array<string, string>> $rows with {name} for the table that the query asks for
     */
    public function willStreamOfTable(array $rows): self
    {
        $this->answers[] = static fn(string $name): Result => new Result(
            [],
            (static function () use ($name, $rows) {
                foreach ($rows as $row) {
                    yield str_replace('{name}', $name, $row);
                }
            })(),
        );

        return $this;
    }

    public function willSummarize(QuerySummary $summary): self
    {
        $this->answers[] = $summary;

        return $this;
    }
}
