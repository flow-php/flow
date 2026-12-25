<?php

declare(strict_types=1);

namespace Flow\Benchmarks\Service\ClickHouse;

use Flow\Benchmarks\Datasets\Datasets;
use Flow\Benchmarks\Pipeline\CanonicalPipeline;
use Flow\ClickHouse\Client\Client;

use function Flow\ETL\Adapter\ClickHouse\clickhouse_pagination_key_asc;
use function Flow\ETL\Adapter\ClickHouse\clickhouse_pagination_key_set;
use function Flow\ETL\Adapter\ClickHouse\from_clickhouse_key_set;
use function Flow\ETL\Adapter\ClickHouse\to_clickhouse_table;
use function Flow\ETL\DSL\data_frame;
use function Flow\Floe\DSL\from_floe;

final readonly class ClickHousePipelineScenario
{
    public function __construct(
        private int $rows,
        private Client $client,
    ) {}

    public function table(): string
    {
        return 'benchmark_pipeline_clickhouse_' . $this->rows;
    }

    public function seed(): void
    {
        ClickHouseConnection::dropTable($this->client, $this->table());
        ClickHouseConnection::createTable($this->client, $this->table());

        data_frame()
            ->read(from_floe(Datasets::orders($this->rows)->floe()))
            ->batchSize(1000)
            ->write(to_clickhouse_table($this->client, $this->table()))
            ->run();
    }

    public function run(): void
    {
        new CanonicalPipeline(
            from_clickhouse_key_set(
                $this->client,
                'SELECT * FROM ' . $this->table(),
                clickhouse_pagination_key_set(clickhouse_pagination_key_asc('order_id')),
            )->withBatchSize(1000),
            'clickhouse',
        )->run();
    }

    public function dropTable(): void
    {
        ClickHouseConnection::dropTable($this->client, $this->table());
    }
}
