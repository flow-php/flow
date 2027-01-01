<?php

declare(strict_types=1);

use function Flow\ClickHouse\DSL\{clickhouse_client, clickhouse_connection_dsn, clickhouse_curl_transport};
use function Flow\ETL\Adapter\ClickHouse\to_clickhouse_table;
use function Flow\ETL\Adapter\PostgreSql\from_pgsql_stream;
use function Flow\ETL\DSL\data_frame;
use function Flow\PostgreSql\DSL\{pgsql_client, pgsql_connection_dsn};

$postgresql = pgsql_client(pgsql_connection_dsn($_ENV['POSTGRESQL_URL']));
$clickhouse = clickhouse_client(clickhouse_curl_transport(clickhouse_connection_dsn($_ENV['CLICKHOUSE_URL'])));

data_frame()
    ->read(from_pgsql_stream($postgresql, 'SELECT id, customer_id, status, created_at FROM orders'))
    ->batchSize(50_000)
    ->write(to_clickhouse_table($clickhouse, 'orders'))
    ->run();
