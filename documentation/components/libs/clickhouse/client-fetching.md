# Fetching and Inserting

[DOC_LINK:/documentation/components/libs/clickhouse.md]

[TOC]

The snippets on this page use this client and this table:

```php
<?php

use function Flow\ClickHouse\DSL\{clickhouse_client, clickhouse_connection_dsn, clickhouse_curl_transport};

$client = clickhouse_client(clickhouse_curl_transport(
    clickhouse_connection_dsn('http://user:password@localhost:8123/analytics'),
));

$client->execute(<<<'SQL'
    CREATE TABLE users (id UInt32, name String, active Bool, created_at DateTime64(6, 'UTC'), tags Map(String, String))
    ENGINE = MergeTree ORDER BY id
    SQL);
```

## insert() - Many Rows

`insert()` takes any iterable of rows, also a generator, and sends them in one INSERT:

```php
<?php

$summary = $client->insert('users', ['id', 'name', 'active', 'created_at', 'tags'], [
    [1, 'Alice', true, new DateTimeImmutable('2027-01-04 12:00:00'), ['team' => 'data']],
    [2, 'Bob', false, new DateTimeImmutable('2027-01-05 12:00:00'), []],
]);

$summary->writtenRows; // 2
$summary->queryId;     // the query_id in system.query_log
```

- The four counts of the summary (`readRows`, `readBytes`, `writtenRows`, `writtenBytes`) are `?int`. `null` means that
  the transport does not know the count.
- Give date columns a `DateTimeInterface` with a year from 1 to 9999. The server can change a raw text without an
  error. It stores `2024-02-30` as 2024-03-01, and hour 25 as the next day. The year 0000 in a `DateTime64(3)` becomes
  2026, and the number `5` in a `Date` becomes 1970-01-06.
- A date object inside an `Array`, a `Map` or a `Tuple` gets the same text as in a column of its type.
- A date object at a place of another type, for example in a `String` column, is refused. Format it as a text first.
- `[]` for a `Map` column is an empty map, also inside an `Array` and inside a `Tuple`.
- A list for a named `Tuple` goes by position: `[1, 2]` for `Tuple(a UInt8, b UInt8)`. A list with another count throws.
  A `Tuple` parameter of a query takes the same list.
- A `null` for a whole `Nullable(Tuple(...))` column fails. Use a `Tuple` with `Nullable` elements.
- A failed `insert()` can leave rows in the table:
  - Over HTTP, a large insert into a table with several partitions can leave a part of its rows.
  - The native transport leaves the rows of the blocks before the failed one.
  - ClickHouse describes [when an insert is atomic](https://clickhouse.com/docs/concepts/features/operations/insert/transactions).
- The server setting `async_insert` is on by default. It changes the time of many small inserts.

`insert()` sends the rows while it reads them: over HTTP as one stream, over the native protocol in blocks of 10,000
rows. Client memory stays flat with a generator:

```php
<?php

$rows = static function (): Generator {
    for ($id = 1; $id <= 1_000_000; $id++) {
        yield [$id, "user {$id}"];
    }
};

$client->insert('users', ['id', 'name'], $rows())->writtenRows; // 1000000
```

- Over HTTP, the request is open while the generator makes rows, so `withTimeout()` of `clickhouse_curl_options()` counts
  that time too.
- Over HTTP, if the generator pauses for longer than the server setting `http_receive_timeout`, 30 seconds by default,
  the server can end the insert with an error.

## fetch() - First Row or Null

```php
<?php

$user = $client->fetch('SELECT id, name FROM users WHERE id = {id:UInt32}', ['id' => 1]);
// ['id' => 1, 'name' => 'Alice']

$user = $client->fetch('SELECT id, name FROM users WHERE id = {id:UInt32}', ['id' => 99]);
// null
```

## fetchOne() - At Most One Row

Returns `null` for no row and throws `TooManyRowsException` for more than one row:

```php
<?php

$user = $client->fetchOne('SELECT id, name FROM users WHERE name = {name:String}', ['name' => 'Bob']);
```

## fetchSingle() - Exactly One Row

Throws `NoResultException` for no row and `TooManyRowsException` for more than one row:

```php
<?php

use Flow\ClickHouse\Exception\NoResultException;

try {
    $user = $client->fetchSingle('SELECT id, name FROM users WHERE id = {id:UInt32}', ['id' => 99]);
} catch (NoResultException $e) {
    // The query returned no rows, exactly one is expected.
}
```

## fetchAll() - All Rows

```php
<?php

foreach ($client->fetchAll('SELECT id, name FROM users ORDER BY id') as $user) {
    echo $user['name'];
}
```

## stream() - Large Results

Yields the rows while ClickHouse still runs the query. Client memory stays flat:

```php
<?php

foreach ($client->stream('SELECT id, name FROM users') as $user) {
    echo $user['name'];
}
```

- Other queries can run on the same client inside the loop.
- If the query fails in the middle, `stream()` throws `QueryException`. The rows before the error are already delivered.
- In a large result, a pause of more than 30 seconds between two rows can cut the connection. Read smaller parts, or let
  the administrator raise `http_send_timeout` in the default profile and restart the server.

## fetchScalar() - Single Value

```php
<?php

$client->fetchScalar('SELECT max(created_at) FROM users'); // '2027-01-05T12:00:00.000000Z'

$client->fetchScalarInt('SELECT count() FROM users');      // 2
$client->fetchScalarFloat('SELECT avg(id) FROM users');    // 1.5
$client->fetchScalarString('SELECT name FROM users WHERE id = 1');
$client->fetchScalarBool('SELECT count() > 1 FROM users'); // true
```

`fetchScalar()` gives `null` for no row. The typed methods throw `InvalidTypeException` for a value of another type, and
for no row.

## Rows as Objects

`fetchInto()`, `fetchOneInto()`, `fetchSingleInto()`, `fetchAllInto()` and `streamInto()` take a
[row mapper](/documentation/components/libs/clickhouse/client-mappers.md) as the first argument.

## Parameters

A placeholder has a name and a ClickHouse type: `{name:Type}`. The array has a value for each name:

```php
<?php

$client->fetchAll(
    'SELECT id FROM users WHERE id IN {ids:Array(UInt32)} AND created_at >= {since:DateTime64(6)}',
    ['ids' => [1, 2], 'since' => new DateTimeImmutable('2027-01-05')],
);

// a table or a column name is a parameter too
$client->fetchAll('SELECT {column:Identifier} FROM {table:Identifier}', ['column' => 'name', 'table' => 'users']);
```

- A value is `null`, a scalar, a `DateTimeInterface`, a `BackedEnum`, a `Stringable`, a list or a map.
- A date needs a placeholder of the type `Date`, `Date32`, `DateTime` or `DateTime64`, or a `String` one, which gets
  the UTC text: `2026-01-02T01:04:05.123456+00:00`.
- A float for a `Decimal` placeholder must fit its scale. Round it first: `round(0.1 + 0.2, 2)` for `Decimal(18, 2)`.
- A value outside the range of the placeholder type throws `InvalidArgumentException` before the query runs. A SQL name
  has the range of its ClickHouse type: `{n:TINYINT}` is `Int8`.
- Over HTTP, one parameter has 131072 bytes at most, and all parameters of a query about 1 MiB. Write larger values with
  `insert()`.

## execute() - Statements

Runs one statement that returns no rows, for example DDL:

```php
<?php

$summary = $client->execute('INSERT INTO users (id, name) SELECT id + 10, name FROM users');

$summary->writtenRows; // 2
```

The summary of a DELETE or an UPDATE has no number of changed rows. ClickHouse does not report it.

## describe(), explain() and estimate()

```php
<?php

$client->describe('SELECT id, name FROM users');
// [['name' => 'id', 'type' => 'UInt32'], ['name' => 'name', 'type' => 'String']]

$plan = $client->explain('SELECT name FROM users WHERE id = {id:UInt32}', ['id' => 1]);
// EXPLAIN json = 1, indexes = 1 as an array

$client->estimate('SELECT name FROM users WHERE id = {id:UInt32}', ['id' => 1]);
// one entry per table: database, table, parts, rows, marks
```

## Errors

```php
<?php

use Flow\ClickHouse\Exception\QueryException;

try {
    $client->fetchAll('SELECT missing FROM users');
} catch (QueryException $e) {
    $e->getCode();    // 47, the error code of ClickHouse, or 0 for an error of the connection
    $e->getMessage(); // the message of the server and the query
    $e->queryId;      // the query_id in system.query_log
}
```

A wrong argument, such as a parameter that does not fit its type, throws `InvalidArgumentException`.
