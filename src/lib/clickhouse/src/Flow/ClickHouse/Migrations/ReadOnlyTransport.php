<?php

declare(strict_types=1);

namespace Flow\ClickHouse\Migrations;

use Flow\ClickHouse\Client\ConnectionParameters;
use Flow\ClickHouse\Client\QuerySummary;
use Flow\ClickHouse\Client\Result;
use Flow\ClickHouse\Client\Transport;

use function iterator_count;

final readonly class ReadOnlyTransport implements Transport
{
    public function __construct(
        private Transport $transport,
        private StatementLog $log,
    ) {}

    public function describe(string $sql, array $parameters = []): array
    {
        return $this->transport->describe($sql, $parameters);
    }

    public function execute(string $sql, array $parameters = []): QuerySummary
    {
        // the server can send an error after the first rows
        iterator_count($this->transport->stream('EXPLAIN AST ' . $sql, $parameters)->rows);
        $this->log->add($sql);

        return new QuerySummary(null, 0, 0, 0, 0);
    }

    public function insert(string $table, array $columns, iterable $rows): QuerySummary
    {
        $this->log->addInsert($table, $columns);

        return new QuerySummary(null, 0, 0, 0, 0);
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
        return $this->transport->stream($sql, $parameters, $columns);
    }
}
