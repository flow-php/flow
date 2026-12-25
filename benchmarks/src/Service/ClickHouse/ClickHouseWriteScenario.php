<?php

declare(strict_types=1);

namespace Flow\Benchmarks\Service\ClickHouse;

use Flow\Benchmarks\Datasets\Datasets;
use Flow\ClickHouse\Client\Client;

use function Flow\ETL\Adapter\ClickHouse\to_clickhouse_table;
use function Flow\ETL\DSL\data_frame;
use function Flow\Floe\DSL\from_floe;

final readonly class ClickHouseWriteScenario
{
    public function __construct(
        private int $rows,
        private Client $client,
    ) {}

    public function table(): string
    {
        return 'benchmark_orders_clickhouse_write_' . $this->rows;
    }

    public function setUp(): void
    {
        Datasets::orders($this->rows)->floe();

        ClickHouseConnection::dropTable($this->client, $this->table());
        ClickHouseConnection::createTable($this->client, $this->table());
    }

    public function run(): void
    {
        data_frame()
            ->read(from_floe(Datasets::orders($this->rows)->floe()))
            ->batchSize(1000)
            ->write(to_clickhouse_table($this->client, $this->table()))
            ->run();
    }

    public function dropTable(): void
    {
        ClickHouseConnection::dropTable($this->client, $this->table());
    }
}
