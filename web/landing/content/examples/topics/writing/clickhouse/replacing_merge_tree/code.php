<?php

declare(strict_types=1);

use function Flow\ClickHouse\DSL\{clickhouse_client,
    clickhouse_connection_dsn,
    clickhouse_curl_transport,
    clickhouse_table_options};
use function Flow\ETL\Adapter\ClickHouse\{from_clickhouse_stream, to_clickhouse_schema_table, to_clickhouse_table};
use function Flow\ETL\Adapter\CSV\from_csv;
use function Flow\ETL\DSL\{data_frame, datetime_schema, ref, schema, string_schema, to_output, uuid_schema};

require __DIR__ . '/vendor/autoload.php';

$client = clickhouse_client(clickhouse_curl_transport(
    clickhouse_connection_dsn('http://flow:flow@127.0.0.1:8143/flow'),
));

$client->execute('DROP TABLE IF EXISTS orders');
$client->execute(to_clickhouse_schema_table(
    schema(uuid_schema('order_id'), datetime_schema('created_at'), string_schema('customer')),
    'orders',
    options: clickhouse_table_options('ReplacingMergeTree', orderBy: ['order_id']),
)->toSql());

data_frame()
    ->read(from_csv(__DIR__ . '/data/orders.csv'))
    ->select('order_id', 'created_at', 'customer')
    ->limit(5)
    ->write(to_clickhouse_table($client, 'orders'))
    ->run();

// the same order_id again: the row that was inserted last replaces the first one
data_frame()
    ->read(from_csv(__DIR__ . '/data/orders.csv'))
    ->select('order_id', 'created_at', 'customer')
    ->limit(2)
    ->withColumn('customer', ref('customer')->upper())
    ->write(to_clickhouse_table($client, 'orders'))
    ->run();

// FINAL gives one row per order_id, also before the server merges the parts
data_frame()
    ->read(from_clickhouse_stream($client, 'SELECT order_id, created_at, customer FROM orders FINAL ORDER BY customer'))
    ->collect()
    ->write(to_output(truncate: false))
    ->run();
