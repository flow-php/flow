<?php

declare(strict_types=1);

use Flow\ETL\Adapter\ClickHouse\Values\Schema\ClickHouseMetadata;

use function Flow\ClickHouse\DSL\{clickhouse_client, clickhouse_connection_dsn, clickhouse_curl_transport};
use function Flow\ETL\Adapter\ClickHouse\{clickhouse_pagination_key_asc,
    clickhouse_pagination_key_desc,
    clickhouse_pagination_key_set,
    from_clickhouse_limit_offset,
    to_clickhouse_schema_table,
    to_clickhouse_table};
use function Flow\ETL\Adapter\CSV\from_csv;
use function Flow\ETL\DSL\{data_frame, datetime_schema, schema, string_schema, to_output, uuid_schema};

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
    ->limit(20)
    ->write(to_clickhouse_table($client, 'orders'))
    ->run();

// two orders can have the same created_at, so order_id makes the key unique
data_frame()
    ->read(
        from_clickhouse_limit_offset(
            $client,
            'SELECT order_id, created_at, customer FROM orders',
            clickhouse_pagination_key_set(
                clickhouse_pagination_key_desc('created_at'),
                clickhouse_pagination_key_asc('order_id'),
            ),
        )
    )
    ->limit(5)
    ->collect()
    ->write(to_output(truncate: false))
    ->run();
