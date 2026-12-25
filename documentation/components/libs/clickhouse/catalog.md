# Catalog

[DOC_LINK:/documentation/components/libs/clickhouse.md]

[TOC]

A catalog describes databases, tables, views and SQL functions as PHP values. Write one in PHP, or read it from a server.

## Tables

```php
<?php

use function Flow\ClickHouse\DSL\{
    clickhouse_client, clickhouse_column, clickhouse_connection_dsn, clickhouse_curl_transport, clickhouse_table,
    clickhouse_table_options
};

$client = clickhouse_client(clickhouse_curl_transport(
    clickhouse_connection_dsn('http://user:password@localhost:8123/analytics'),
));

$orders = clickhouse_table(
    'orders',
    [
        clickhouse_column('id', 'UInt64'),
        clickhouse_column('customer', 'LowCardinality(String)'),
        clickhouse_column('price', 'Decimal(18, 2)'),
        clickhouse_column('created_at', "DateTime64(6, 'UTC')"),
    ],
    clickhouse_table_options(orderBy: ['customer', 'id'], partitionBy: 'toYYYYMM(created_at)'),
);

$client->execute($orders->toSql());
```

Types, expressions, engines, codecs and TTLs are SQL text. The library does not quote them, so never build them from user
input.

## Columns

```php
<?php

use Flow\ClickHouse\Schema\DefaultKind;

use function Flow\ClickHouse\DSL\{clickhouse_column, clickhouse_table, clickhouse_table_options};

$events = clickhouse_table('events', [
    clickhouse_column('id', 'UUID', DefaultKind::DEFAULT, 'generateUUIDv7()'),
    clickhouse_column('created_at', 'DateTime', codec: 'Delta, ZSTD'),
    clickhouse_column('day', 'Date', DefaultKind::MATERIALIZED, 'toDate(created_at)'),
    clickhouse_column('note', 'Nullable(String)', comment: 'free text', ttl: 'created_at + INTERVAL 30 DAY'),
], clickhouse_table_options(orderBy: ['created_at']));

$client->execute($events->toSql());
```

`DefaultKind` also has `ALIAS` and `EPHEMERAL`.

## Table Options

```php
<?php

use function Flow\ClickHouse\DSL\{clickhouse_column, clickhouse_table, clickhouse_table_options};

$prices = clickhouse_table(
    'prices',
    [
        clickhouse_column('product', 'String'),
        clickhouse_column('day', 'Date'),
        clickhouse_column('price', 'Decimal(18, 2)'),
        clickhouse_column('version', 'UInt64'),
    ],
    clickhouse_table_options(
        engine: 'ReplacingMergeTree(version)',
        orderBy: ['product', 'day'],
        primaryKey: ['product'],
        partitionBy: 'toYYYYMM(day)',
        ttl: 'day + INTERVAL 2 YEAR',
        settings: ['index_granularity' => 4096],
        indexes: ['price_range price TYPE minmax GRANULARITY 1'],
        checks: ['positive CHECK price >= 0'],
        comment: 'daily prices',
    ),
);

$client->execute($prices->toSql());
```

`sampleBy` and `projections` are the other options. The default engine is `MergeTree`.

## Views and Functions

```php
<?php

use function Flow\ClickHouse\DSL\{
    clickhouse_column, clickhouse_materialized_view, clickhouse_sql_function, clickhouse_table,
    clickhouse_table_options, clickhouse_view
};

$bigOrders = clickhouse_view('big_orders', 'SELECT * FROM orders WHERE price > 1000');

$daily = clickhouse_table(
    'daily_orders',
    [clickhouse_column('day', 'Date'), clickhouse_column('orders', 'UInt64')],
    clickhouse_table_options('SummingMergeTree', orderBy: ['day']),
);

// writes the rows of each INSERT into orders to daily_orders
$dailyView = clickhouse_materialized_view(
    'daily_orders_mv',
    'daily_orders',
    'SELECT toDate(created_at) AS day, count() AS orders FROM orders GROUP BY day',
);

$withTax = clickhouse_sql_function('price_with_tax', '(price) -> price * 1.23');

foreach ([$bigOrders, $daily, $dailyView, $withTax] as $object) {
    $client->execute($object->toSql());
}
```

A SQL function belongs to the server, not to a database.

## Create, Replace and Drop

```php
<?php

use function Flow\ClickHouse\DSL\{
    clickhouse_column, clickhouse_database, clickhouse_sql_function, clickhouse_table, clickhouse_table_options,
    clickhouse_view
};

$visits = clickhouse_table('visits', [clickhouse_column('id', 'UInt64')], clickhouse_table_options(orderBy: ['id']));

echo $visits->toSqlIfNotExists();  // CREATE TABLE IF NOT EXISTS `visits` ...
echo $visits->toDropSql();         // DROP TABLE `visits`
echo $visits->toDropSqlIfExists(); // DROP TABLE IF EXISTS `visits`

echo clickhouse_view('last_visits', 'SELECT * FROM visits LIMIT 10')->toSqlOrReplace();
// CREATE OR REPLACE VIEW `last_visits` AS SELECT * FROM visits LIMIT 10

echo clickhouse_sql_function('double', 'x -> x * 2')->toSqlOrReplace();
// CREATE OR REPLACE FUNCTION `double` AS x -> x * 2

echo clickhouse_database('shop')->toSql(); // CREATE DATABASE `shop`
```

Tables, views, materialized views, functions and databases all have `toSql()`, `toDropSql()` and `toDropSqlIfExists()`.
`toSql()` of a database does not create its tables and views.

## Writing a Catalog

```php
<?php

use function Flow\ClickHouse\DSL\{clickhouse_catalog, clickhouse_database, clickhouse_manual_catalog_provider};

$catalog = clickhouse_catalog(
    [clickhouse_database('analytics', [$orders, $daily], [$bigOrders], [$dailyView])],
    [$withTax],
);

$catalog->get('analytics')->table('orders')->columnNames();
// ['id', 'customer', 'price', 'created_at']

$provider = clickhouse_manual_catalog_provider($catalog);
```

`normalize()` gives a catalog as an array, for example for a file, and `Catalog::fromArray()` reads it back.

## Reading a Catalog

```php
<?php

use function Flow\ClickHouse\DSL\clickhouse_client_catalog_provider;

$catalog = clickhouse_client_catalog_provider($client)->get();

foreach ($catalog->all() as $database) {
    $database->tableNames();
}

$catalog->functions(); // every SQL function of the server
$catalog->unmanaged;   // names of objects that a catalog cannot describe

// one table
$client->table('orders')->columnNames();
```

Without the second argument, the provider reads the database of the connection. Pass a list for other ones:
`clickhouse_client_catalog_provider($client, ['analytics', 'reports'])`.

A table with a secret in its engine is in `unmanaged`, because the server hides the secret. Examples are `MySQL`,
`PostgreSQL`, `S3`, `URL` with a password, and `Kafka` with SASL.

## Excluding Objects

An excluded object is not in the catalog:

```php
<?php

use Flow\ClickHouse\Schema\Exclusion\SchemaObjectType;

use function Flow\ClickHouse\DSL\{
    clickhouse_client_catalog_provider, clickhouse_exclude_any, clickhouse_exclude_exact, clickhouse_exclude_scoped,
    clickhouse_exclude_starts_with
};

$catalog = clickhouse_client_catalog_provider($client, exclusionPolicy: clickhouse_exclude_any(
    clickhouse_exclude_starts_with('tmp_'),
    clickhouse_exclude_exact('events'),
    clickhouse_exclude_scoped(clickhouse_exclude_starts_with('other_app_'), SchemaObjectType::FUNCTION),
))->get();
```

| Function                                               | Excludes                                                     |
|--------------------------------------------------------|--------------------------------------------------------------|
| `clickhouse_exclude_exact($name)`                      | objects with this name                                       |
| `clickhouse_exclude_starts_with($prefix)`              | names that start with this text                              |
| `clickhouse_exclude_ends_with($suffix)`                | names that end with this text                                |
| `clickhouse_exclude_pattern($pattern)`                 | names that match a regular expression, such as `/^tmp_\d+$/` |
| `clickhouse_exclude_database($name)`                   | every table and view of a database                           |
| `clickhouse_exclude_scoped($policy, $type, $database)` | as the policy, for one object type, one database, or both    |
| `clickhouse_exclude_any(...$policies)`                 | what at least one of the policies excludes                   |

To leave out every object of one type, use `NameExclusionPolicy::any()`:

```php
<?php

use Flow\ClickHouse\Schema\Exclusion\{NameExclusionPolicy, SchemaObjectType};

use function Flow\ClickHouse\DSL\clickhouse_exclude_scoped;

$noFunctions = clickhouse_exclude_scoped(NameExclusionPolicy::any(), SchemaObjectType::FUNCTION);
```

For another rule, implement `ExclusionPolicy`.

## Several Sources

If two providers have an object of one name, the last provider wins:

```php
<?php

use function Flow\ClickHouse\DSL\{
    clickhouse_catalog, clickhouse_chain_catalog_provider, clickhouse_client_catalog_provider, clickhouse_database,
    clickhouse_manual_catalog_provider
};

$catalog = clickhouse_chain_catalog_provider(
    clickhouse_client_catalog_provider($client),
    clickhouse_manual_catalog_provider(clickhouse_catalog([clickhouse_database('reports')])),
)->get();
```

## Schema Diff

The comparator gives the statements that turn one catalog into another:

```php
<?php

use function Flow\ClickHouse\DSL\{
    clickhouse_catalog, clickhouse_catalog_comparator, clickhouse_client_catalog_provider, clickhouse_column,
    clickhouse_database, clickhouse_table, clickhouse_table_options
};

$orders = clickhouse_table(
    'orders',
    [
        clickhouse_column('id', 'UInt64'),
        clickhouse_column('customer', 'LowCardinality(String)'),
        clickhouse_column('price', 'Decimal(18, 2)'),
        clickhouse_column('created_at', "DateTime64(6, 'UTC')"),
        clickhouse_column('note', 'String'),
    ],
    clickhouse_table_options(orderBy: ['customer', 'id'], partitionBy: 'toYYYYMM(created_at)'),
);

$diff = clickhouse_catalog_comparator($client)->compare(
    clickhouse_client_catalog_provider($client)->get(),
    clickhouse_catalog(
        [clickhouse_database('analytics', [$orders, $daily, $events, $prices], [$bigOrders], [$dailyView])],
        [$withTax],
    ),
);

$diff->isEmpty();             // false
$statements = $diff->generate();
// ['ALTER TABLE `analytics`.`orders` ADD COLUMN `note` String AFTER `created_at`']
```

To write the statements to files, use [migrations](/documentation/components/libs/clickhouse/migrations.md).

- What the target does not have is dropped: databases, tables, columns and views. Review the statements.
- An [excluded](#excluding-objects) or an unmanaged object is never dropped.
- A SQL function that only the server has gets no statement, because another application can own it.
- For `DROP ... IF EXISTS`, pass `dropIfExists: true` to `compare()`.
- The server writes both sides, so the comparison creates and drops empty objects with the name `flow_diff_<hex>`. Run
  it on a development database, with the right to create and drop tables, views and functions.

## Renames

If a new column or table has the definition of a removed one, the diff renames it and the rows stay. A single candidate
is a rename at any similarity of the names. Among several candidates, `SimilarNameRenameStrategy` takes the most similar
name, and only a name that is at least 50% similar. Below that limit, the diff drops one column and adds one, so the
rows of the old column are lost. For another limit, pass `new SimilarNameRenameStrategy(70.0)`.

To drop and create instead, turn renames off:

```php
<?php

use Flow\ClickHouse\Schema\Diff\NoRenameStrategy;

use function Flow\ClickHouse\DSL\clickhouse_catalog_comparator;

$comparator = clickhouse_catalog_comparator($client, new NoRenameStrategy());
```

With several candidates, `StrictRenameStrategy` renames nothing. For another rule, implement `RenameStrategy`:
`resolve()` returns the candidates that are renames, and `allowsRenames()` returns `true`.

A table that is renamed and changed in one diff needs more than half of its columns equal. With fewer, the diff drops
the old table with its rows.

## Generated Statements

| Change                                     | Statement                                                                         |
|--------------------------------------------|-----------------------------------------------------------------------------------|
| Database                                   | `CREATE DATABASE`, `DROP DATABASE`                                                |
| Table                                      | `CREATE TABLE`, `RENAME TABLE`, `DROP TABLE`                                      |
| Column                                     | `ADD COLUMN`, `RENAME COLUMN`, `DROP COLUMN`                                      |
| Type that holds each old value             | `MODIFY COLUMN`, for example `Int32` to `Int64` or `String` to `Nullable(String)` |
| Default                                    | `MATERIALIZE COLUMN`, then `MODIFY COLUMN`, so old rows keep their value          |
| `MATERIALIZED` expression                  | `MODIFY COLUMN`, then `MATERIALIZE COLUMN`, so old rows get the new value         |
| Comment, codec, TTL, settings, `SAMPLE BY` | the `MODIFY` or `REMOVE` form. A new or shorter TTL deletes expired rows at once  |
| Skip index, projection                     | `ADD` and `MATERIALIZE`, or `DROP`                                                |
| Check                                      | `ADD CONSTRAINT`, `DROP CONSTRAINT`. A new check does not check old rows          |
| View                                       | `CREATE VIEW`, `CREATE OR REPLACE VIEW`, `DROP VIEW`                              |
| Query of a materialized view               | `MODIFY QUERY`                                                                    |
| SQL function                               | `CREATE FUNCTION`, `CREATE OR REPLACE FUNCTION`                                   |

A view with `*` does not show a new column until you create the view again. The diff gives no statement for it.

## Refused Changes

If no statement keeps the data, `compare()` throws a `SchemaException` that names the object and the way out:

| Change                                                                | Way out                                                         |
|-----------------------------------------------------------------------|-----------------------------------------------------------------|
| `ORDER BY`, primary key, partition key, engine, `index_granularity`   | [create the table again](#change-the-sort-key-or-the-engine)    |
| A type that cannot hold each old value, such as `Int64` to `Int32`    | add a new column and copy the values in an own migration        |
| A stored column to `ALIAS` or `EPHEMERAL`                             | add a new column and copy the values in an own migration        |
| Drop or rename of a key column, or rename of a column of a projection | write the steps in an own migration                             |
| Drop or rename of a column or a table that a view uses                | change the view in the same target, or use an own migration     |
| The target table of a materialized view                               | write the steps in an own migration                             |
| Drop of a database with objects that the source catalog does not show | keep the database in the target, or drop it in an own migration |
| An ALTER that the engine of the table does not have                   | drop and create the table in an own migration                   |

## Change the Sort Key or the Engine

```php
<?php

use function Flow\ClickHouse\DSL\{clickhouse_column, clickhouse_table, clickhouse_table_options};

$client->execute(clickhouse_table(
    'prices_new',
    [
        clickhouse_column('product', 'String'),
        clickhouse_column('day', 'Date'),
        clickhouse_column('price', 'Decimal(18, 2)'),
        clickhouse_column('version', 'UInt64'),
    ],
    clickhouse_table_options(engine: 'ReplacingMergeTree(version)', orderBy: ['day', 'product']),
)->toSql());

// stop every process that writes to prices
$client->execute('INSERT INTO prices_new SELECT * FROM prices');
$client->execute('EXCHANGE TABLES prices AND prices_new');

// compare the row counts, then drop the old rows
$client->execute('DROP TABLE prices_new');
```

`EXCHANGE TABLES` swaps both names in one step. If `async_insert` is on, which is the default, an INSERT during the swap
can fail with code 741. Its rows are not written, so send it again.

## Replicated Tables

- In a database with another engine than `Replicated`, CREATE, DROP and RENAME of a table run on the connected server only.
  `toSql()` has no `ON CLUSTER`.
- Each generated ALTER of a `Replicated*` table waits for all replicas. For a stopped replica, read
  [Migrations](/documentation/components/libs/clickhouse/migrations.md#replicated-tables).
- ClickHouse keeps the table comment and the settings of a `Replicated*` table on each replica. The diff changes them
  only in a database with the engine `Replicated`. Else, use `ON CLUSTER` in an own migration.
- The server fills `{database}` and `{table}` in the path of a `Replicated*` table once, at the CREATE. A renamed table
  keeps its old path.
- A copy of a `Replicated*` table under a new name fails with code 253 (same path) or 36 (`{uuid}` in the path). Give it
  another path, or use a database with the engine `Replicated`.
