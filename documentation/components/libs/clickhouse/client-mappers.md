# Row Mappers

[DOC_LINK:/documentation/components/libs/clickhouse.md]

[TOC]

A row mapper turns a row into another value. Give it to `fetchInto()`, `fetchOneInto()`, `fetchSingleInto()`,
`fetchAllInto()` or `streamInto()`.

## Types from the Result

Without a type, `clickhouse_type_mapper()` casts each column to the Flow type of its ClickHouse type:

```php
<?php

use function Flow\ClickHouse\DSL\{
    clickhouse_client, clickhouse_connection_dsn, clickhouse_curl_transport, clickhouse_type_mapper
};

$client = clickhouse_client(clickhouse_curl_transport(
    clickhouse_connection_dsn('http://user:password@localhost:8123/analytics'),
));

$row = $client->fetchSingleInto(
    clickhouse_type_mapper(),
    "SELECT toUInt32(1) AS id, toDate('2027-01-04') AS day",
);

$row['id'];  // 1
$row['day']; // DateTimeImmutable
```

The [type table](/documentation/components/libs/clickhouse/client-types.md) shows the result for each ClickHouse type.

## Your Own Type

```php
<?php

use function Flow\ClickHouse\DSL\clickhouse_type_mapper;
use function Flow\Types\DSL\{type_integer, type_string, type_structure};

$rows = $client->fetchAllInto(
    clickhouse_type_mapper(type_structure(['id' => type_integer(), 'name' => type_string()])),
    "SELECT toUInt64(1) AS id, 'Alice' AS name",
);
// [['id' => 1, 'name' => 'Alice']]
```

## Constructor

Column names must equal the parameter names. Rename a column with `AS`:

```php
<?php

use function Flow\ClickHouse\DSL\clickhouse_constructor_mapper;

final readonly class User
{
    public function __construct(
        public int $id,
        public string $name,
        public ?string $email = null,
    ) {}
}

$user = $client->fetchSingleInto(
    clickhouse_constructor_mapper(User::class),
    "SELECT toUInt32(1) AS id, 'Alice' AS name",
);
```

The constructor gets the values of `fetch()`, so a date is text. To get typed values, put the type mapper in front:

```php
<?php

use function Flow\ClickHouse\DSL\{clickhouse_constructor_mapper, clickhouse_type_mapper};

final readonly class Visit
{
    public function __construct(
        public int $id,
        public DateTimeImmutable $day,
    ) {}
}

$visit = $client->fetchSingleInto(
    clickhouse_type_mapper(next: clickhouse_constructor_mapper(Visit::class)),
    "SELECT toUInt32(1) AS id, toDate('2027-01-04') AS day",
);
```

## Static Factory

The method must be public and static. It gets the row:

```php
<?php

use function Flow\ClickHouse\DSL\clickhouse_static_factory_mapper;

final readonly class Product
{
    private function __construct(public int $id, public string $label) {}

    public static function fromRow(array $row): self
    {
        return new self($row['id'], strtoupper($row['name']));
    }
}

$product = $client->fetchSingleInto(
    clickhouse_static_factory_mapper(Product::class, 'fromRow'),
    "SELECT toUInt32(1) AS id, 'lamp' AS name",
);
```

## Your Own Mapper

Implement `RowMapper`. The `Context` has the client, the query, its parameters, the result columns, the catalog, and the
values that you gave to the client:

```php
<?php

use Flow\ClickHouse\Client\RowMapper;
use Flow\ClickHouse\Client\RowMapper\Context;

use function Flow\ClickHouse\DSL\{clickhouse_client, clickhouse_connection_dsn, clickhouse_curl_transport};
use function Flow\Types\DSL\type_string;

/** @implements RowMapper<string> */
final readonly class PriceMapper implements RowMapper
{
    public function map(array $row, Context $context): string
    {
        return $row['price'] . ' ' . $context->get('currency', type_string());
    }
}

$client = clickhouse_client(
    clickhouse_curl_transport(clickhouse_connection_dsn('http://user:password@localhost:8123/analytics')),
    context: ['currency' => 'EUR'],
);

$client->fetchSingleInto(new PriceMapper(), "SELECT toDecimal64('9.99', 2) AS price"); // '9.99 EUR'
```

| Method                                   | Returns                                            |
|------------------------------------------|----------------------------------------------------|
| `client()`                               | the client, for another query                      |
| `query()`, `parameters()`                | the query and its parameters                       |
| `columns()`                              | the names and ClickHouse types of the result       |
| `rowType()`                              | the Flow structure type of the result              |
| `catalog()`                              | the catalog of the client, or `null`               |
| `get($key, $type)`, `has($key)`, `all()` | the values of the `context` argument of the client |

A mapper that fails throws `MappingException`.
