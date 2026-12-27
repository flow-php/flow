<?php

declare(strict_types=1);

namespace Flow\ClickHouse\Migrations;

use Flow\ClickHouse\Client\ConnectionParameters;
use Flow\ClickHouse\Client\QuerySummary;
use Flow\ClickHouse\Client\Result;
use Flow\ClickHouse\Client\Transport;

final readonly class LoggedTransport implements Transport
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
        $summary = $this->transport->execute($sql, $parameters);
        $this->log->add($sql);

        return $summary;
    }

    public function insert(string $table, array $columns, iterable $rows): QuerySummary
    {
        $summary = $this->transport->insert($table, $columns, $rows);
        $this->log->addInsert($table, $columns);

        return $summary;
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
