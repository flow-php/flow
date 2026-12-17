# Cursors

[DOC_LINK:/documentation/components/libs/postgresql.md]

[TOC]

A cursor holds the full result of a query in client memory and converts each row when you read it. For large results,
use [stream()](/documentation/components/libs/postgresql/client-fetching.md#stream---large-results).

## Creating a Cursor

```php
<?php

use function Flow\PostgreSql\DSL\{pgsql_client, pgsql_connection};

$client = pgsql_client(pgsql_connection('host=localhost dbname=mydb'));

// Create cursor for a query
$cursor = $client->cursor('SELECT * FROM large_table WHERE active = $1', [true]);
```

## Iterating with iterate()

The `iterate()` method returns a generator that yields the rows of the cursor:

```php
<?php

function processEvent(array $row): void { /* your code */ }

$cursor = $client->cursor('SELECT * FROM events ORDER BY created_at');

foreach ($cursor->iterate() as $row) {
    processEvent($row);
}
```

You can also use the cursor directly as an iterator (implements `IteratorAggregate`):

```php
<?php

function processEvent(array $row): void { /* your code */ }

foreach ($cursor as $row) {
    processEvent($row);
}
```

## Object Mapping with map()

Map rows to objects while maintaining memory efficiency:

```php
<?php

readonly class Event
{
    public function __construct(
        public int $id,
        public string $type,
        public array $payload,
        public \DateTimeImmutable $createdAt,
    ) {}
}

$cursor = $client->cursor('SELECT id, type, payload, created_at AS createdAt FROM events');

foreach ($cursor->map(Event::class) as $event) {
    // Each iteration creates one object
    echo "{$event->type}: {$event->id}\n";
}
```

### Custom Mapper

Override the default mapper for specific mapping logic:

```php
<?php

function processEvent(array $event): void { /* your code */ }

use Flow\PostgreSql\Client\RowMapper;

readonly class EventMapper implements RowMapper
{
    public function map(string $class, array $row): object
    {
        return new Event(
            id: (int) $row['id'],
            type: $row['type'],
            payload: json_decode($row['payload'], true),
            createdAt: new \DateTimeImmutable($row['created_at']),
        );
    }
}

foreach ($cursor->map(Event::class, new EventMapper()) as $event) {
    processEvent($event);
}
```

## Row-by-Row with next()

Fetch rows manually with `next()`:

```php
<?php

$cursor = $client->cursor('SELECT * FROM users');

while (($row = $cursor->next()) !== null) {
    echo $row['name'] . "\n";

    // the full result is already in client memory: free() releases it
    if ($row['id'] > 1000) {
        break;
    }
}
```

## Counting Rows

Get the total count (available after cursor creation):

```php
<?php

$cursor = $client->cursor('SELECT * FROM users WHERE active = $1', [true]);

echo "Total rows: " . $cursor->count() . "\n";

foreach ($cursor->iterate() as $row) {
    // Process rows
}
```

## Memory

```php
<?php

function processAuditEntry(array $row): void { /* your code */ }

// all rows in client memory, all converted at once
foreach ($client->fetchAll('SELECT * FROM audit_log') as $row) {
    processAuditEntry($row);
}

// all rows in client memory, each row converted when you read it
foreach ($client->cursor('SELECT * FROM audit_log') as $row) {
    processAuditEntry($row);
}

// one chunk of 1,000 rows in client memory
foreach ($client->stream('SELECT * FROM audit_log') as $row) {
    processAuditEntry($row);
}
```

## Resource Cleanup

A cursor frees its result when:

1. Iteration completes (all rows consumed)
2. The cursor object is garbage collected
3. You explicitly call `free()`

For early termination, call `free()` to release resources immediately:

```php
<?php

$cursor = $client->cursor('SELECT * FROM large_table');

function foundWhat(array $row): bool { /* your code */ return true; }

foreach ($cursor->iterate() as $row) {
    if (foundWhat($row)) {
        $cursor->free();  // release the result now
        break;
    }
}
```

## Batched Processing

Process rows in batches for bulk operations:

```php
<?php

function processBatch(array $batch): void { /* your code */ }

$cursor = $client->cursor('SELECT * FROM products');

$batch = [];
$batchSize = 100;

foreach ($cursor->iterate() as $row) {
    $batch[] = $row;

    if (count($batch) >= $batchSize) {
        processBatch($batch);
        $batch = [];
    }
}

// Process remaining
if (count($batch) > 0) {
    processBatch($batch);
}
```

## Cursor vs fetchAll vs stream

| Method       | Client memory                      | Best for                                      |
|--------------|------------------------------------|-----------------------------------------------|
| `fetchAll()` | All rows, converted at once        | Small results                                 |
| `cursor()`   | All rows, each converted when read | Small results, `count()`, `map()`             |
| `stream()`   | One chunk of 1,000 rows            | Large results, and any result of unknown size |
