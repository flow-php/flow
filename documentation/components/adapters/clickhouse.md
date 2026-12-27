---
package: flow-php/etl-adapter-clickhouse
---

# ETL Adapter: ClickHouse

[PACKAGE_NAV]

[TOC]

The adapter reads and writes ClickHouse tables with the client of the
[ClickHouse library](/documentation/components/libs/clickhouse.md).

## Installation

For the installation instructions, read the [installation page](/documentation/installation/packages/etl-adapter-clickhouse.md).

## Extractors

| Extractor                      | Best for                               | Queries      | Needs unique keys |
|--------------------------------|----------------------------------------|--------------|-------------------|
| `from_clickhouse_stream`       | Any size                               | One          | No                |
| `from_clickhouse_key_set`      | A read that survives a lost connection | One per page | Yes               |
| `from_clickhouse_limit_offset` | Small results in pages                 | One per page | Yes               |

Each page runs the query again. Use the stream unless the read must survive a lost connection.

All extractors have `withBatchSize($rows)`, `withMaximum($rows)` and `withSchema($schema)`. Without `withSchema()`, the
schema comes from the server. A type that Flow does not know throws `SchemaNotDerivableException`:
[cast it in the query or pass a schema](/documentation/components/libs/clickhouse/client-types.md#types-without-a-flow-type).

## Extractor - Stream

```php
<?php

use function Flow\ClickHouse\DSL\{clickhouse_client, clickhouse_connection_dsn, clickhouse_curl_transport};
use function Flow\ETL\Adapter\ClickHouse\from_clickhouse_stream;
use function Flow\ETL\DSL\{data_frame, to_output};

$client = clickhouse_client(clickhouse_curl_transport(
    clickhouse_connection_dsn('http://user:password@localhost:8123/analytics'),
));

data_frame()
    ->read(from_clickhouse_stream(
        $client,
        'SELECT id, name, email FROM users WHERE id > {min:UInt64}',
        ['min' => 1],
    ))
    ->write(to_output())
    ->run();
```

- [Parameters](/documentation/components/libs/clickhouse/client-fetching.md#parameters) have a name and a ClickHouse type.
- If the query fails in the middle, the rows before the error are already delivered.

## Extractor - LIMIT/OFFSET Pagination

The order is a key set, not a part of the query. The server reads and drops all rows before the offset, so late pages are
slow:

```php
<?php

use function Flow\ETL\Adapter\ClickHouse\{
    clickhouse_pagination_key_asc, clickhouse_pagination_key_set, from_clickhouse_limit_offset
};
use function Flow\ETL\DSL\{data_frame, to_output};

data_frame()
    ->read(from_clickhouse_limit_offset(
        $client,
        'SELECT id, name FROM users',
        clickhouse_pagination_key_set(clickhouse_pagination_key_asc('id')),
    )->withBatchSize(1000)->withMaximum(10_000))
    ->write(to_output())
    ->run();
```

## Extractor - Keyset Pagination

Each page starts after the last key of the page before:

```php
<?php

use function Flow\ETL\Adapter\ClickHouse\{
    clickhouse_pagination_key_asc, clickhouse_pagination_key_desc, clickhouse_pagination_key_set,
    from_clickhouse_key_set
};
use function Flow\ETL\DSL\{data_frame, to_output};

data_frame()
    ->read(from_clickhouse_key_set(
        $client,
        'SELECT id, name, created_at FROM users',
        clickhouse_pagination_key_set(
            clickhouse_pagination_key_desc('created_at'),
            clickhouse_pagination_key_asc('id'),
        ),
    )->withBatchSize(10_000))
    ->write(to_output())
    ->run();
```

- The keys must be columns of the result, and must have no NULL. Together they must be unique.
- A ClickHouse primary key is not unique. Choose columns that are unique in your data.
- A key has one of these types, also inside `Nullable` or `LowCardinality`:
  - `Int8` to `Int256`, `UInt8` to `UInt256`, `Decimal`
  - `String`, `FixedString`, `UUID`, `Enum8`, `Enum16`, `IPv4`, `IPv6`, `Bool`
  - `Date`, `Date32`, `DateTime`, `DateTime64`, `Time`, `Time64`
- Each other type is refused, for example a float (NaN has no place in a comparison), an array, a map or a tuple.
- Parameter names must not start with `flow_`.

## Loader

One batch is one INSERT. Batches of 10,000 to 100,000 rows are good:

```php
<?php

use function Flow\ETL\Adapter\ClickHouse\to_clickhouse_table;
use function Flow\ETL\DSL\{data_frame, from_array};

data_frame()
    ->read(from_array([
        ['id' => 1, 'name' => 'Alice', 'email' => 'alice@example.com'],
        ['id' => 2, 'name' => 'Bob', 'email' => 'bob@example.com'],
    ]))
    ->batchSize(50_000)
    ->write(to_clickhouse_table($client, 'users'))
    ->run();
```

For a table of another database, write `analytics.users`.

A failed load keeps the batches before it. Over HTTP, an update or a delete can send several statements for one batch. If
one of them fails, the error says how many are applied. You can run an update or a delete by key again.

A failed update or delete statement throws `Flow\ETL\Foundation\Exception\RuntimeException` with the code of the server,
and its `getPrevious()` is the `QueryException` of the library.

These values fail a load:

- a NULL for a column that is not `Nullable`
- a date outside the range of the column, and a date-time with a year below 1 or above 9999
- a number outside the range of the column, or with more fraction digits than a `Decimal` column has. Round it first
- a boolean for a number column, except `UInt8` and `Float64`, which store 1 or 0
- a time with a fraction for a `Time` column. Use `Time64(6)`

The fraction of a date-time or a time is cut to the precision of the column.

A backed enum is stored by its value: `Status::Active` with the value `'active'` is stored as `active`. An enum without
a value is stored by the name of its case.

### Update

`Operation::UPDATE` changes the rows that the key columns find. The other columns of the batch are the new values:

```php
<?php

use Flow\ETL\Adapter\ClickHouse\IO\Loader\Operation;

use function Flow\ETL\Adapter\ClickHouse\{clickhouse_update_options, to_clickhouse_table};
use function Flow\ETL\DSL\{data_frame, from_array};

data_frame()
    ->read(from_array([
        ['id' => 1, 'name' => 'Alice Updated'],
        ['id' => 2, 'name' => 'Bob Updated'],
    ]))
    ->write(
        to_clickhouse_table($client, 'users')
            ->withOperation(Operation::UPDATE)
            ->withUpdateOptions(clickhouse_update_options(['id'])),
    )
    ->run();
```

- An update rewrites parts of the table, so use large batches.
- A column of the sorting key or the partition key cannot change. Delete the rows and insert them again.
- A date-time key is cut to the precision of its column, as in an INSERT.
- Rows with only key columns throw, because an update needs a new value.
- Options that the operation does not read throw, for example `withUpdateOptions()` without `withOperation()`.

### Lightweight Update

For small updates, `Operation::LIGHTWEIGHT_UPDATE` does not rewrite the parts. The table needs two settings:

```php
<?php

use Flow\ETL\Adapter\ClickHouse\IO\Loader\Operation;

use function Flow\ETL\Adapter\ClickHouse\{clickhouse_update_options, to_clickhouse_table};
use function Flow\ETL\DSL\{data_frame, from_array};

$client->execute(<<<'SQL'
    CREATE TABLE stock (id UInt64, quantity Int64) ENGINE = MergeTree ORDER BY id
    SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1
    SQL);

data_frame()
    ->read(from_array([['id' => 1, 'quantity' => 12]]))
    ->write(
        to_clickhouse_table($client, 'stock')
            ->withOperation(Operation::LIGHTWEIGHT_UPDATE)
            ->withUpdateOptions(clickhouse_update_options(['id'])),
    )
    ->run();
```

### Delete

```php
<?php

use Flow\ETL\Adapter\ClickHouse\IO\Loader\Operation;

use function Flow\ETL\Adapter\ClickHouse\{clickhouse_delete_options, to_clickhouse_table};
use function Flow\ETL\DSL\{data_frame, from_array};

data_frame()
    ->read(from_array([['id' => 1], ['id' => 3]]))
    ->write(
        to_clickhouse_table($client, 'users')
            ->withOperation(Operation::DELETE)
            ->withDeleteOptions(clickhouse_delete_options(['id'])),
    )
    ->run();
```

ClickHouse does not report how many rows an update or a delete changed.

### Instead of an Upsert

ClickHouse has no `ON CONFLICT`. Insert the new version of a row into a `ReplacingMergeTree`, and read with `FINAL`:

```php
<?php

use function Flow\ETL\Adapter\ClickHouse\{from_clickhouse_stream, to_clickhouse_table};
use function Flow\ETL\DSL\{data_frame, from_array, to_output};

$client->execute(<<<'SQL'
    CREATE TABLE prices (product String, price Float64, version UInt64)
    ENGINE = ReplacingMergeTree(version) ORDER BY product
    SQL);

data_frame()
    ->read(from_array([
        ['product' => 'lamp', 'price' => 10.5, 'version' => 1],
        ['product' => 'lamp', 'price' => 12.5, 'version' => 2],
    ]))
    ->write(to_clickhouse_table($client, 'prices'))
    ->run();

data_frame()
    ->read(from_clickhouse_stream($client, 'SELECT product, price FROM prices FINAL')) // lamp, 12.5
    ->write(to_output())
    ->run();
```

The columns of `ORDER BY` decide which rows are versions of one row.

## Schema Conversion

### Creating a Table from a Flow Schema

```php
<?php

use Flow\ETL\Adapter\ClickHouse\Values\Schema\ClickHouseMetadata;

use function Flow\ClickHouse\DSL\clickhouse_table_options;
use function Flow\ETL\Adapter\ClickHouse\to_clickhouse_schema_table;
use function Flow\ETL\DSL\{datetime_schema, int_schema, schema, string_schema};

$schema = schema(
    int_schema('id', metadata: ClickHouseMetadata::sortingKey()),
    string_schema('status', metadata: ClickHouseMetadata::type('LowCardinality(String)')),
    string_schema('note', nullable: true),
    datetime_schema('created_at', zone: 'UTC'),
);

$table = to_clickhouse_schema_table(
    $schema,
    'orders',
    options: clickhouse_table_options(partitionBy: 'toYYYYMM(created_at)'),
);

$client->execute($table->toSql());
```

- The [type table](/documentation/components/libs/clickhouse/client-types.md#flow-to-clickhouse) shows the column types.
  To change them, pass a `TypesMap`.
- A key column is never `Nullable`, unless `ClickHouseMetadata::type()` says so.
- Enum, time zone, XML, HTML and JSON columns become `String`, and come back as `string`.
- The conversion refuses a date-time with an offset as its zone, such as `+02:00`. Use a named zone, such as
  `Europe/Warsaw`.
- A structure field with the name `null` fails at `CREATE TABLE`, because ClickHouse reserves it. Rename the field.

### Creating a Table from a Query

The schema of a query keeps the ClickHouse type of each column, so a new table gets the same types:

```php
<?php

use function Flow\ClickHouse\DSL\clickhouse_table_options;
use function Flow\ETL\Adapter\ClickHouse\{from_clickhouse_stream, to_clickhouse_schema_table};

$table = to_clickhouse_schema_table(
    from_clickhouse_stream($client, 'SELECT id, name FROM users')->schema(),
    'users_copy',
    options: clickhouse_table_options(orderBy: ['id']),
);

$table->columns[0]->type; // 'UInt64', as in the table users

$client->execute($table->toSql());
```

### Column Metadata

| Method                                                                | Sets                                                           |
|-----------------------------------------------------------------------|----------------------------------------------------------------|
| `ClickHouseMetadata::type($type)`                                     | the full ClickHouse type, for example `LowCardinality(String)` |
| `ClickHouseMetadata::precision($precision)`, `scale($scale)`          | `Decimal(precision, scale)` for a numeric string               |
| `ClickHouseMetadata::sortingKey($position)`                           | a column of `ORDER BY`                                         |
| `ClickHouseMetadata::primaryKey($position)`                           | a column of `PRIMARY KEY`                                      |
| `ClickHouseMetadata::default($expression)`                            | `DEFAULT`. The expression is SQL text: `"'new'"`, `'now()'`    |
| `ClickHouseMetadata::materialized($expression)`, `alias($expression)` | `MATERIALIZED` and `ALIAS`                                     |
| `ClickHouseMetadata::ephemeral($expression)`                          | `EPHEMERAL`                                                    |
| `ClickHouseMetadata::codec($codec)`, `ttl($expression)`               | the codec and the TTL of the column                            |
| `ClickHouseMetadata::comment($comment)`                               | the comment of the column                                      |

Join several entries with `merge()`:

```php
<?php

use Flow\ETL\Adapter\ClickHouse\Values\Schema\ClickHouseMetadata;

use function Flow\ETL\Adapter\ClickHouse\to_clickhouse_schema_table;
use function Flow\ETL\DSL\{definition_from_type, int_schema, schema};
use function Flow\Types\DSL\type_numeric_string;

echo to_clickhouse_schema_table(schema(
    int_schema('id', metadata: ClickHouseMetadata::sortingKey()),
    definition_from_type(
        'price',
        type_numeric_string(),
        metadata: ClickHouseMetadata::precision(18)->merge(ClickHouseMetadata::scale(2)),
    ),
), 'products')->toSql();
```

### Reading a Table as a Flow Schema

```php
<?php

use function Flow\ETL\Adapter\ClickHouse\{clickhouse_table_to_flow_schema, to_clickhouse_schema_table};

$orders = $client->table('orders');
$schema = clickhouse_table_to_flow_schema($orders);

// an equal table: the engine and the other table options are not in the schema
$copy = to_clickhouse_schema_table($schema, 'orders_copy', options: $orders->options);
```

### Column Order

`clickhouse_schema_sort_by_type()` puts the keys first, then sorts by type and by name:

```php
<?php

use function Flow\ETL\Adapter\ClickHouse\clickhouse_schema_sort_by_type;

$schema = $schema->sort(clickhouse_schema_sort_by_type());
```

## DSL Functions Reference

| Function                                                                          | Description                       |
|-----------------------------------------------------------------------------------|-----------------------------------|
| `from_clickhouse_stream($client, $query, $parameters)`                            | Read one query as a stream        |
| `from_clickhouse_key_set($client, $query, $keySet, $parameters)`                  | Read pages after the last key     |
| `from_clickhouse_limit_offset($client, $query, $orderBy, $parameters)`            | Read pages with LIMIT and OFFSET  |
| `clickhouse_pagination_key_asc($column)`                                          | Ascending key                     |
| `clickhouse_pagination_key_desc($column)`                                         | Descending key                    |
| `clickhouse_pagination_key_set(...$keys)`                                         | Key set of one or more keys       |
| `to_clickhouse_table($client, $table)`                                            | Write to a table                  |
| `clickhouse_update_options($primaryKeys)`                                         | Key columns of an update          |
| `clickhouse_delete_options($primaryKeys)`                                         | Key columns of a delete           |
| `to_clickhouse_schema_table($schema, $tableName, $database, $typesMap, $options)` | Flow schema to a ClickHouse table |
| `clickhouse_table_to_flow_schema($table, $typesMap)`                              | ClickHouse table to a Flow schema |
| `clickhouse_schema_sort_by_type($typesMap)`                                       | Sort the columns of a schema      |
