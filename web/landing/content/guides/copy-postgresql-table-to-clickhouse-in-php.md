---
seo_title: 'PostgreSQL to ClickHouse in PHP: copy a table and keep it in sync'
seo_description: 'Copy a PostgreSQL table to ClickHouse in PHP: a million rows in under seven seconds with 50Mb of memory. Every next run sends only the changed rows.'
group: Importing data
actions: [Import]
tags: [PostgreSQL, ClickHouse]
problem: 'One INSERT per row sends 16 rows per second'
proof_label: 'Order items into ClickHouse per second'
proof_before: '16'
proof_after: '149,000'
published: '2026-12-25'
updated: '2026-12-25'
examples: [writing/clickhouse/replacing_merge_tree, writing/clickhouse/insert, reading/postgresql/key_set]
---

# Copy a PostgreSQL table to ClickHouse in PHP and keep it in sync

Let's say our shop keeps its orders in PostgreSQL, a million order items by now.
The analytics team works in ClickHouse and wants the orders there, fresh every few minutes.
No report runs on the database that takes the checkout, so we need to copy the data.

> These scripts need PostgreSQL and ClickHouse, so they run only on your machine, not in the playground.

## The tables

First we need some orders, so let's create them.
Every order has three items, and `updated_at` says when the order changed for the last time.

```php ignore
<?php

declare(strict_types=1);

use function Flow\ETL\Adapter\PostgreSql\to_pgsql_table;
use function Flow\ETL\DSL\{data_frame, from_array};
use function Flow\PostgreSql\DSL\{
    column,
    column_type_bigint,
    column_type_integer,
    column_type_numeric,
    column_type_text,
    column_type_timestamp,
    create,
    pgsql_client,
    pgsql_connection_dsn,
};

require __DIR__ . '/vendor/autoload.php';

$orders = (int) ceil((int) ($argv[1] ?? 10_000) / 3);
$client = pgsql_client(pgsql_connection_dsn('postgres://shop:secret@127.0.0.1:5432/shop'));

$client->execute(
    create()->table('orders')
        ->column(column('id', column_type_bigint())->primaryKey())
        ->column(column('customer_id', column_type_bigint())->notNull())
        ->column(column('status', column_type_text())->notNull())
        ->column(column('created_at', column_type_timestamp())->notNull())
        ->column(column('updated_at', column_type_timestamp())->notNull())
);
$client->execute(create()->index('orders_updated_at')->on('orders')->columns('updated_at'));
$client->execute(
    create()->table('order_items')
        ->column(column('id', column_type_bigint())->primaryKey())
        ->column(column('order_id', column_type_bigint())->notNull())
        ->column(column('category', column_type_text())->notNull())
        ->column(column('product', column_type_text())->notNull())
        ->column(column('quantity', column_type_integer())->notNull())
        ->column(column('price', column_type_numeric(10, 2))->notNull())
);

$generateOrders = static function () use ($orders): Generator {
    for ($id = 1; $id <= $orders; $id++) {
        $createdAt = new DateTimeImmutable('@' . (1_700_000_000 + $id * 60));

        yield [
            'id' => $id,
            'customer_id' => $id % 1000 + 1,
            'status' => ['paid', 'shipped', 'delivered'][$id % 3],
            'created_at' => $createdAt,
            'updated_at' => $createdAt,
        ];
    }
};

$generateItems = static function () use ($orders): Generator {
    $categories = ['peripherals', 'displays', 'video', 'audio', 'storage'];

    for ($id = 1; $id <= $orders * 3; $id++) {
        yield [
            'id' => $id,
            'order_id' => intdiv($id - 1, 3) + 1,
            'category' => $categories[$id % 5],
            'product' => 'Product ' . ($id % 200),
            'quantity' => $id % 4 + 1,
            'price' => number_format($id % 500 + 9.99, 2, '.', ''),
        ];
    }
};

data_frame()
    ->read(from_array($generateOrders()))
    ->batchSize(10_000)
    ->write(to_pgsql_table($client, 'orders'))
    ->run();

data_frame()
    ->read(from_array($generateItems()))
    ->batchSize(10_000)
    ->write(to_pgsql_table($client, 'order_items'))
    ->run();

echo "orders: {$orders} rows\n";
echo 'order_items: ' . $orders * 3 . " rows\n";
```

Run it as `php seed.php 1000000` to get the version we measure below.

The script uses [flow-php/postgresql](/documentation/components/libs/postgresql), Flow's own PostgreSQL library.
In a real shop the application or a trigger sets `updated_at` on every change of the order, also when only one of its items changes.
The sync below depends on it, and the index on that column lets PostgreSQL find the changed orders.

## Copy a PostgreSQL table to ClickHouse with one INSERT per row

The first thing that comes to mind is a loop: fetch the items, send them to ClickHouse one by one.
ClickHouse speaks HTTP, so `curl` is enough.

```php ignore
<?php

declare(strict_types=1);

$database = new PDO('pgsql:host=127.0.0.1;dbname=shop', 'shop', 'secret', [PDO::ATTR_ERRMODE => PDO::ERRMODE_EXCEPTION]);

$curl = curl_init();
curl_setopt_array($curl, [CURLOPT_POST => true, CURLOPT_RETURNTRANSFER => true, CURLOPT_USERPWD => 'shop:secret']);

$clickhouse = static function (string $query, string $body = '') use ($curl): void {
    curl_setopt($curl, CURLOPT_URL, 'http://127.0.0.1:8123/?database=shop&query=' . rawurlencode($query));
    curl_setopt($curl, CURLOPT_POSTFIELDS, $body);
    $response = curl_exec($curl);

    if (curl_getinfo($curl, CURLINFO_HTTP_CODE) !== 200) {
        throw new RuntimeException((string) $response);
    }
};

$clickhouse('DROP TABLE IF EXISTS order_items_naive');
$clickhouse(
    'CREATE TABLE order_items_naive (
        id UInt64,
        order_id UInt64,
        customer_id UInt64,
        status String,
        category String,
        product String,
        quantity UInt32,
        price Decimal(10, 2),
        created_at DateTime,
        updated_at DateTime
    ) ENGINE = MergeTree ORDER BY id'
);

$items = $database->query(
    'SELECT i.id, i.order_id, o.customer_id, o.status, i.category, i.product, i.quantity, i.price, o.created_at, o.updated_at
     FROM order_items i JOIN orders o ON o.id = i.order_id
     ORDER BY i.id'
)->fetchAll(PDO::FETCH_ASSOC);

foreach ($items as $item) {
    $clickhouse('INSERT INTO order_items_naive FORMAT JSONEachRow', json_encode($item, JSON_THROW_ON_ERROR));
}
```

It doesn't fail. It's just very slow.
We stopped it after 240 seconds, and ClickHouse had 3,795 rows.
That's sixteen rows per second, and we have a million of them.

## Why one INSERT per row is slow in ClickHouse

ClickHouse is built to take many rows in one `INSERT`.
A single row goes through the same steps as a big batch: the server puts it in a queue, waits a moment for more rows, writes them and only then answers.
Our loop waits for that answer before it sends the next row, about 0.06 seconds every time.

There is a second problem. `fetchAll()` loads the whole result into memory, so the script needs more of it with every new order.

## Copy the table with Flow

Flow needs PHP 8.5 or newer.

```bash
composer require flow-php/etl flow-php/etl-adapter-postgresql flow-php/etl-adapter-clickhouse
```

The PostgreSQL library needs the `pgsql` and `pg_query` extensions, see its [installation page](/documentation/installation/packages/postgresql).

And this is the whole copy:

```php ignore
<?php

declare(strict_types=1);

use function Flow\ClickHouse\DSL\{clickhouse_client, clickhouse_connection_dsn, clickhouse_curl_transport, clickhouse_table_options};
use function Flow\ETL\Adapter\ClickHouse\{to_clickhouse_schema_table, to_clickhouse_table};
use function Flow\ETL\Adapter\PostgreSql\{from_pgsql_key_set, pgsql_pagination_key_asc, pgsql_pagination_key_set};
use function Flow\ETL\DSL\{data_frame, datetime_schema, definition_from_type, int_schema, schema, string_schema};
use function Flow\PostgreSql\DSL\{col, eq, pgsql_client, pgsql_connection_dsn, select, table};
use function Flow\Types\DSL\type_numeric_string;
use Flow\ETL\Adapter\ClickHouse\Values\Schema\ClickHouseMetadata;

require __DIR__ . '/vendor/autoload.php';

$postgresql = pgsql_client(pgsql_connection_dsn('postgres://shop:secret@127.0.0.1:5432/shop'));
$clickhouse = clickhouse_client(clickhouse_curl_transport(clickhouse_connection_dsn('http://shop:secret@127.0.0.1:8123/shop')));

$orderItems = schema(
    int_schema('id', metadata: ClickHouseMetadata::sortingKey()),
    int_schema('order_id'),
    int_schema('customer_id'),
    string_schema('status', metadata: ClickHouseMetadata::type('LowCardinality(String)')),
    string_schema('category', metadata: ClickHouseMetadata::type('LowCardinality(String)')),
    string_schema('product'),
    int_schema('quantity'),
    definition_from_type(
        'price',
        type_numeric_string(),
        metadata: ClickHouseMetadata::precision(10)->merge(ClickHouseMetadata::scale(2)),
    ),
    datetime_schema('created_at'),
    datetime_schema('updated_at'),
);

$clickhouse->execute('DROP TABLE IF EXISTS order_items');
$clickhouse->execute(to_clickhouse_schema_table(
    $orderItems,
    'order_items',
    options: clickhouse_table_options('ReplacingMergeTree(updated_at)'),
)->toSql());

data_frame()
    ->read(
        from_pgsql_key_set(
            $postgresql,
            select(
                col('order_items.id'),
                col('order_items.order_id'),
                col('orders.customer_id'),
                col('orders.status'),
                col('order_items.category'),
                col('order_items.product'),
                col('order_items.quantity'),
                col('order_items.price'),
                col('orders.created_at'),
                col('orders.updated_at'),
            )
                ->from(table('order_items'))
                ->join(table('orders'), eq(col('orders.id'), col('order_items.order_id'))),
            pgsql_pagination_key_set(pgsql_pagination_key_asc('order_items.id')),
        )->withSchema($orderItems)
    )
    ->batchSize(50_000)
    ->write(to_clickhouse_table($clickhouse, 'order_items'))
    ->run();

printf("rows in ClickHouse: %d\n", $clickhouse->fetchScalarInt('SELECT count() FROM order_items'));
```

```text
rows in ClickHouse: 1000002
```

The script drops the ClickHouse table and starts from zero, so it's only for the first load.

We write the schema once and use it twice. [`to_clickhouse_schema_table`](/documentation/components/adapters/clickhouse) creates the ClickHouse table from it, and `withSchema()` gives the same types to the rows we read.
The price stays a numeric string on the way and lands in a `Decimal(10, 2)` column, so the revenue has no rounding errors of a float.

[`from_pgsql_key_set`](/documentation/components/adapters/postgresql) reads the table page by page, and every page starts after the last id of the previous one.
The join runs in PostgreSQL, so ClickHouse gets one wide table and the reports don't need a join.
The key is `order_items.id` and not just `id`, because both tables have an `id` column.

`batchSize(50_000)` is the answer to our slow loop. One batch is one `INSERT`, so a million rows need about twenty of them.

`ReplacingMergeTree(updated_at)` prepares the table for the sync. When two rows have the same sorting key, here the `id`, ClickHouse keeps the one with the newest `updated_at`.
The sorting key has to be unique for every item and must never change, so don't put the `status` there.

## Keep ClickHouse in sync with PostgreSQL

Orders change after the copy. Let's cancel every hundredth one:

```sql
UPDATE orders SET status = 'cancelled', updated_at = now() WHERE id % 100 = 0;
```

We don't need to copy everything again. The sync is the same pipeline with one `where`, and we can run it from cron every few minutes:

```php ignore
<?php

declare(strict_types=1);

use function Flow\ClickHouse\DSL\{clickhouse_client, clickhouse_connection_dsn, clickhouse_curl_transport};
use function Flow\ETL\Adapter\ClickHouse\to_clickhouse_table;
use function Flow\ETL\Adapter\PostgreSql\{from_pgsql_key_set, pgsql_pagination_key_asc, pgsql_pagination_key_set};
use function Flow\ETL\DSL\{data_frame, datetime_schema, definition_from_type, int_schema, schema, string_schema};
use function Flow\PostgreSql\DSL\{cast, col, column_type_timestamp, eq, gt, param, pgsql_client, pgsql_connection_dsn, select, table};
use function Flow\Types\DSL\type_numeric_string;
use Flow\ETL\Adapter\ClickHouse\Values\Schema\ClickHouseMetadata;

require __DIR__ . '/vendor/autoload.php';

$postgresql = pgsql_client(pgsql_connection_dsn('postgres://shop:secret@127.0.0.1:5432/shop'));
$clickhouse = clickhouse_client(clickhouse_curl_transport(clickhouse_connection_dsn('http://shop:secret@127.0.0.1:8123/shop')));

$orderItems = schema(
    int_schema('id', metadata: ClickHouseMetadata::sortingKey()),
    int_schema('order_id'),
    int_schema('customer_id'),
    string_schema('status', metadata: ClickHouseMetadata::type('LowCardinality(String)')),
    string_schema('category', metadata: ClickHouseMetadata::type('LowCardinality(String)')),
    string_schema('product'),
    int_schema('quantity'),
    definition_from_type(
        'price',
        type_numeric_string(),
        metadata: ClickHouseMetadata::precision(10)->merge(ClickHouseMetadata::scale(2)),
    ),
    datetime_schema('created_at'),
    datetime_schema('updated_at'),
);

$since = $clickhouse->fetchScalarString('SELECT toString(max(updated_at) - INTERVAL 5 MINUTE) FROM order_items');

data_frame()
    ->read(
        from_pgsql_key_set(
            $postgresql,
            select(
                col('order_items.id'),
                col('order_items.order_id'),
                col('orders.customer_id'),
                col('orders.status'),
                col('order_items.category'),
                col('order_items.product'),
                col('order_items.quantity'),
                col('order_items.price'),
                col('orders.created_at'),
                col('orders.updated_at'),
            )
                ->from(table('order_items'))
                ->join(table('orders'), eq(col('orders.id'), col('order_items.order_id')))
                ->where(gt(col('orders.updated_at'), cast(param(1), column_type_timestamp()))),
            pgsql_pagination_key_set(pgsql_pagination_key_asc('order_items.id')),
            [$since],
        )->withSchema($orderItems)
    )
    ->batchSize(50_000)
    ->write(to_clickhouse_table($clickhouse, 'order_items'))
    ->run();

printf("count(): %d\n", $clickhouse->fetchScalarInt('SELECT count() FROM order_items'));
printf("count() FINAL: %d\n", $clickhouse->fetchScalarInt('SELECT count() FROM order_items FINAL'));
```

```text
count(): 1010016
count() FINAL: 1000002
```

ClickHouse itself knows where we stopped: it's the newest `updated_at` in the table. There is no state file to lose.

We go five minutes back from there on purpose.
A transaction that commits late keeps the older `updated_at`, and without the overlap we never see that order.
Reading some rows twice is harmless, because `ReplacingMergeTree` replaces them.
The overlap has to be longer than your longest transaction, and longer than one run of the copy.

A changed order sends all its items again. We changed 3,333 orders, and the sync sent 10,014 rows in 0.8 seconds.

### Delete rows from ClickHouse

The `where` can't find a row that is gone from PostgreSQL.
A shop usually cancels an order instead of deleting it, and then the new status is just another change.
When you do delete rows, pass their ids to a second pipeline:

```php ignore
<?php

declare(strict_types=1);

use function Flow\ClickHouse\DSL\{clickhouse_client, clickhouse_connection_dsn, clickhouse_curl_transport};
use function Flow\ETL\Adapter\ClickHouse\{clickhouse_delete_options, to_clickhouse_table};
use function Flow\ETL\DSL\{data_frame, from_array};
use Flow\ETL\Adapter\ClickHouse\IO\Loader\Operation;

require __DIR__ . '/vendor/autoload.php';

$clickhouse = clickhouse_client(clickhouse_curl_transport(clickhouse_connection_dsn('http://shop:secret@127.0.0.1:8123/shop')));

data_frame()
    ->read(from_array([['id' => 200], ['id' => 400]]))
    ->write(
        to_clickhouse_table($clickhouse, 'order_items')
            ->withOperation(Operation::DELETE)
            ->withDeleteOptions(clickhouse_delete_options(['id']))
    )
    ->run();
```

## Read the synced table with FINAL

Now the analytics team can ask for the revenue per month and category:

```php ignore
<?php

declare(strict_types=1);

use function Flow\ClickHouse\DSL\{clickhouse_client, clickhouse_connection_dsn, clickhouse_curl_transport};
use function Flow\ETL\Adapter\ClickHouse\from_clickhouse_stream;
use function Flow\ETL\DSL\{data_frame, to_output};

require __DIR__ . '/vendor/autoload.php';

data_frame()
    ->read(from_clickhouse_stream(
        clickhouse_client(clickhouse_curl_transport(clickhouse_connection_dsn('http://shop:secret@127.0.0.1:8123/shop'))),
        <<<'SQL'
            SELECT toStartOfMonth(created_at) AS month, category, sum(price * quantity) AS revenue, uniqExact(order_id) AS orders
            FROM order_items FINAL
            WHERE status != 'cancelled'
            GROUP BY month, category
            ORDER BY month, category
            SQL,
    ))
    ->collect()
    ->write(to_output(truncate: false))
    ->run();
```

The first five rows of 45:

```text
+------------+-------------+-------------+--------+
|      month |    category |     revenue | orders |
+------------+-------------+-------------+--------+
| 2023-11-01 |       audio |  8806815.73 |  13657 |
| 2023-11-01 |    displays |   8950812.8 |  13888 |
| 2023-11-01 | peripherals |  8971635.12 |  13656 |
| 2023-11-01 |     storage |  8871830.08 |  13656 |
| 2023-11-01 |       video |   8950812.8 |  13888 |
```

The important word is `FINAL`.
ClickHouse removes the old versions of a row in the background, at a time we don't control. Until then the table has both the old order and the cancelled one.
`FINAL` keeps only the newest version while it reads.

Without it the report shows no error, it shows wrong numbers. Right after our sync 29 of the 45 rows were wrong, because the old versions were still in the sums.
The audio revenue of November 2023 was 9,020,252.80 instead of 8,806,815.73.
`FINAL` costs some time: the report took 0.05 seconds with it and 0.04 without.

## How long does it take to copy a table to ClickHouse in PHP

PHP 8.5, order items with ten columns, both databases on the same machine:

| Code                          | Rows sent | Time | Peak memory |
|-------------------------------|-----------|------|-------------|
| One `INSERT` per row, stopped | 3,795     | 240s | -           |
| Flow, the first copy          | 100,002   | 0.8s | 50Mb        |
| Flow, the first copy          | 1,000,002 | 6.7s | 50Mb        |
| Flow, the sync                | 10,014    | 0.8s | 26Mb        |

Ten times more rows, and the memory stays the same.

## Where to go from here

To fill the PostgreSQL table from a file first, read [import a CSV file into MySQL or PostgreSQL](/guides/import-csv-file-into-mysql-or-postgresql-in-php).
To make the same rows searchable, see [index a database table in Elasticsearch](/guides/index-database-table-in-elasticsearch-with-php).
To see which query takes the time in a slow sync, see [trace SQL queries in PHP](/guides/trace-sql-queries-in-php).
