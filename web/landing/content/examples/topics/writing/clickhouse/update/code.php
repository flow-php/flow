<?php

declare(strict_types=1);

use Flow\ETL\Adapter\ClickHouse\IO\Loader\Operation;
use Flow\ETL\Adapter\ClickHouse\Values\Schema\ClickHouseMetadata;

use function Flow\ClickHouse\DSL\{clickhouse_client, clickhouse_connection_dsn, clickhouse_curl_transport};
use function Flow\ETL\Adapter\ClickHouse\{clickhouse_update_options,
    from_clickhouse_stream,
    to_clickhouse_schema_table,
    to_clickhouse_table};
use function Flow\ETL\Adapter\CSV\from_csv;
use function Flow\ETL\DSL\{data_frame, datetime_schema, ref, schema, string_schema, to_output, uuid_schema};

require __DIR__ . '/vendor/autoload.php';

$client = clickhouse_client(clickhouse_curl_transport(
    clickhouse_connection_dsn('http://flow:flow@127.0.0.1:8143/flow'),
));

$client->execute('DROP TABLE IF EXISTS orders');
$client->execute(to_clickhouse_schema_table(
    schema(
        uuid_schema('order_id', metadata: ClickHouseMetadata::sortingKey()),
        datetime_schema('created_at'),
        string_schema('customer'),
    ),
    'orders',
)->toSql());

data_frame()
    ->read(from_csv(__DIR__ . '/data/orders.csv'))
    ->select('order_id', 'created_at', 'customer')
    ->limit(5)
    ->write(to_clickhouse_table($client, 'orders'))
    ->run();

// order_id finds the rows, customer gets the new value, created_at keeps its value
data_frame()
    ->read(from_csv(__DIR__ . '/data/orders.csv'))
    ->select('order_id', 'customer')
    ->limit(2)
    ->withColumn('customer', ref('customer')->upper())
    ->write(
        to_clickhouse_table($client, 'orders')
            ->withOperation(Operation::UPDATE)
            ->withUpdateOptions(clickhouse_update_options(['order_id']))
    )
    ->run();

data_frame()
    ->read(from_clickhouse_stream($client, 'SELECT order_id, created_at, customer FROM orders ORDER BY customer'))
    ->collect()
    ->write(to_output(truncate: false))
    ->run();
