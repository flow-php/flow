# Types

[DOC_LINK:/documentation/components/libs/clickhouse.md]

[TOC]

## ClickHouse to PHP

`fetch()` gives plain PHP values. `clickhouse_type_mapper()` and the ETL extractors give the values of the Flow type:

| ClickHouse type                                            | `fetch()`                               | Flow type                       |
|------------------------------------------------------------|-----------------------------------------|---------------------------------|
| `Int8` to `Int64`, `UInt8` to `UInt32`                     | `int`                                   | `type_integer()`                |
| `UInt64`, `Int128`, `Int256`, `UInt128`, `UInt256`         | `string`, for example `'42'`            | `type_numeric_string()`         |
| `Decimal`                                                  | `string`, without zeros at the end      | `type_numeric_string()`         |
| `Float32`, `Float64`                                       | `float`                                 | `type_float()`                  |
| `Bool`                                                     | `bool`                                  | `type_boolean()`                |
| `String`, `FixedString`, `Enum8`, `Enum16`, `IPv4`, `IPv6` | `string`                                | `type_string()`                 |
| `UUID`                                                     | `string`                                | `type_uuid()`                   |
| `Date`, `Date32`                                           | `'2027-01-04'`                          | `type_date()`                   |
| `DateTime`, `DateTime64` up to 6 digits                    | `'2027-01-04T12:00:00Z'`, always in UTC | `type_datetime()` with the zone |
| `Time`, `Time64` up to 6 digits                            | `'12:00:00.500'`                        | `type_time()`                   |
| `Array(T)`                                                 | `list`                                  | `type_list(T)`                  |
| `Map(K, V)` with string or integer keys                    | `array`                                 | `type_map(K, V)`                |
| `Tuple(a T, b U)`                                          | `array` with the names                  | `type_structure()`              |
| `Nested(a T, b U)`                                         | `list` of arrays                        | `type_list()` of a structure    |
| `Nullable(T)`                                              | the value or `null`                     | `type_optional(T)`              |
| `LowCardinality(T)`, `SimpleAggregateFunction(f, T)`       | as `T`                                  | as `T`                          |

- `fetch()` gives `BFloat16`, `Point`, `Ring`, `Interval*`, `Variant`, `Dynamic` and `JSON` as they arrive.
- ClickHouse writes a float `-0.0` as `0.0`.
- PHP turns the text key `'1'` of a `Map(String, V)` into the integer `1`. `fetch()` returns the row. The type mapper and the extractors throw `TypeMappingException`.

If a `Map` with text keys has whole numbers as keys, change the keys in the query, or read the column as text:

```sql
SELECT mapApply((k, v) -> (concat('k_', k), v), counts) AS counts FROM events;
SELECT toJSONString(counts) AS counts FROM events;
```

## Types without a Flow Type

For these types, the type mapper throws `TypeMappingException`, and the extractors throw `SchemaNotDerivableException`.
Cast them in the query:

```php
<?php

use function Flow\ClickHouse\DSL\{
    clickhouse_client, clickhouse_connection_dsn, clickhouse_curl_transport, clickhouse_type_mapper
};

$client = clickhouse_client(clickhouse_curl_transport(
    clickhouse_connection_dsn('http://user:password@localhost:8123/analytics'),
));

$client->fetchAllInto(
    clickhouse_type_mapper(),
    "SELECT toDateTime64(created_at, 6, 'UTC') AS created_at FROM (SELECT now64(9) AS created_at)",
);
```

| ClickHouse type                      | In the query                              |
|--------------------------------------|-------------------------------------------|
| `DateTime64(7)` to `DateTime64(9)`   | `toDateTime64(c, 6, 'UTC')`               |
| `Tuple(UInt8, String)` without names | `CAST(c, 'Tuple(id UInt8, name String)')` |
| `Point`                              | `CAST(c, 'Tuple(x Float64, y Float64)')`  |
| `BFloat16`                           | `toFloat32(c)`                            |
| `IntervalDay` and the other ones     | `toInt64(c)`                              |
| `JSON`                               | `toJSONString(c)`                         |
| `Variant`, `Dynamic`                 | `toString(c)`                             |

An extractor of the [adapter](/documentation/components/adapters/clickhouse.md) also takes the schema from you:

```php
<?php

use function Flow\ETL\Adapter\ClickHouse\from_clickhouse_stream;
use function Flow\ETL\DSL\{data_frame, datetime_schema, float_schema, schema, to_output};

data_frame()
    ->read(from_clickhouse_stream(
        $client,
        "SELECT now64(9, 'UTC') AS created_at, toBFloat16(1.5) AS score",
    )->withSchema(schema(datetime_schema('created_at'), float_schema('score'))))
    ->write(to_output())
    ->run();
```

- A `DateTime64(9)` loses the digits after the sixth one. To keep them, use `string_schema()`.
- `withSchema()` does not give names to the values of a `Point` or of a `Tuple` without names. Cast these two in the
  query.

## Your Own Mapping

`TypesMap` changes the mapping in both directions. The key is a full type, such as `Decimal(18, 2)`, or a name:

```php
<?php

use Flow\ClickHouse\Schema\TypesMap;
use Flow\Types\Type\Native\StringType;

use function Flow\ClickHouse\DSL\{
    clickhouse_client, clickhouse_connection_dsn, clickhouse_curl_transport, clickhouse_type_mapper
};
use function Flow\Types\DSL\{type_float, type_json};

$typesMap = new TypesMap(
    flowTypes: ['Decimal(18, 2)' => type_float(), 'JSON' => type_json()],
    clickHouseTypes: [StringType::class => 'LowCardinality(String)'],
);

$client = clickhouse_client(
    clickhouse_curl_transport(clickhouse_connection_dsn('http://user:password@localhost:8123/analytics')),
    $typesMap,
);

$client->fetchSingleInto(clickhouse_type_mapper(), "SELECT CAST('9.99', 'Decimal(18, 2)') AS price");
// ['price' => 9.99]
```

A `JSON` column changes the document. Integers become text, and `1.10` becomes `1.1`. A key with `null` or
`{}` is missing, and a date-time text changes its form. To keep the document, use a `String` column.

## Flow to ClickHouse

`TypesMap::toClickHouseType()` gives the column type for a Flow type:

```php
<?php

use Flow\ClickHouse\Schema\TypesMap;

use function Flow\Types\DSL\{type_datetime, type_list, type_optional, type_string};

$typesMap = new TypesMap();

$typesMap->toClickHouseType(type_optional(type_string()));     // Nullable(String)
$typesMap->toClickHouseType(type_list(type_string()));         // Array(String)
$typesMap->toClickHouseType(type_datetime('Europe/Warsaw'));   // DateTime64(6, 'Europe/Warsaw')
```

| Flow type                                 | ClickHouse type           |
|-------------------------------------------|---------------------------|
| `type_integer()`                          | `Int64`                   |
| `type_float()`                            | `Float64`                 |
| `type_boolean()`                          | `Bool`                    |
| `type_string()`                           | `String`                  |
| enum, time zone, XML, HTML and JSON types | `String`                  |
| `type_uuid()`                             | `UUID`                    |
| `type_date()`                             | `Date32`                  |
| `type_datetime($zone)`                    | `DateTime64(6, '<zone>')` |
| `type_time()`                             | `Time64(6)`               |
| `type_list(T)`                            | `Array(T)`                |
| `type_map(K, V)`                          | `Map(K, V)`               |
| `type_structure()`                        | `Tuple(name T, ...)`      |
| `type_optional(T)`                        | `Nullable(T)`             |

- `type_numeric_string()` needs a precision. Give it a type:
  `new TypesMap(clickHouseTypes: [NumericStringType::class => 'Decimal(18, 2)'])`. The
  [schema conversion](/documentation/components/adapters/clickhouse.md#column-metadata) of the adapter has it.
- `Array`, `Map` and `Tuple` cannot be `Nullable`.
