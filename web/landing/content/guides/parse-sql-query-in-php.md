---
seo_title: Parse a SQL query in PHP with the PostgreSQL parser
seo_description: 'A regex finds seven tables in a query that reads four. Parse SQL in PHP with libpg_query, the parser of PostgreSQL: list the tables, allow only one SELECT, add LIMIT and count.'
group: SQL
problem: 'A regex finds tables that are not there'
proof_label: 'Tables found in one query'
proof_before: '7, 3 wrong'
proof_after: '4 of 4'
published: '2026-11-30'
updated: '2026-11-30'
---

# Parse a SQL query in PHP

Let's say our application has a report builder. Analysts save their own SQL, and we run it on a PostgreSQL replica.
Before we run a query, we want to know which tables it reads, and that it's one `SELECT` and nothing else.

> These scripts need the `pg_query` extension, so they run only on your machine, not in the playground.

## The query

This is one of the saved reports. Let's put it into `report.sql`.

```sql
WITH recent_orders AS (
    SELECT o.customer_id, o.amount
    FROM orders o
    WHERE o.created_at > now() - interval '30 days'
)
SELECT c.email, sum(r.amount) AS revenue, 'from invoices' AS source
FROM customers AS c
JOIN recent_orders r ON r.customer_id = c.id
LEFT JOIN billing.refunds rf ON rf.customer_id = c.id
WHERE c.country IN (SELECT code FROM countries WHERE active)
  AND extract(year FROM c.created_at) = 2026
GROUP BY c.email
ORDER BY revenue DESC
```

It reads four tables: `orders`, `customers`, `billing.refunds` and `countries`.

## Find the tables in a SQL query with a regex

The first idea is always a regex. A table is the word after `FROM` or `JOIN`, right?

```php ignore
<?php

declare(strict_types=1);

$sql = file_get_contents(__DIR__ . '/report.sql');

preg_match_all('/\b(?:FROM|JOIN)\s+([a-z_][\w.]*)/i', $sql, $matches);

echo implode("\n", array_unique($matches[1])), "\n";
```

```text
orders
invoices
customers
recent_orders
billing.refunds
countries
c.created_at
```

Seven tables, and three of them don't exist.
`invoices` is a word inside a string. `recent_orders` is the name of the `WITH` query, not a table. `c.created_at` is a column, it comes from `extract(year FROM c.created_at)`.

## Why a regex can't parse SQL

A regex sees words. It can't tell a word in a string from a word in a function call or in a subquery.
We can add a case for strings, then one for `WITH`, then one for `extract`. The next report brings a comment or a quoted name, and we start again.

SQL needs a parser, and PostgreSQL already has one.
[libpg_query](https://github.com/pganalyze/libpg_query) by pganalyze takes the parser out of the PostgreSQL server and makes a library of it. It reads SQL the same way the database does.

## Parse SQL in PHP with libpg_query

The parser needs PHP 8.3 or newer and the `pg_query` extension, which we install with [PIE](https://github.com/php/pie).

```bash
pie install flow-php/pg-query-ext
composer require flow-php/postgresql
```

```php ignore
<?php

declare(strict_types=1);

use function Flow\PostgreSql\DSL\{sql_parse, sql_query_functions, sql_query_tables};

require __DIR__ . '/vendor/autoload.php';

$query = sql_parse(file_get_contents(__DIR__ . '/report.sql'));

foreach (sql_query_tables($query)->all() as $table) {
    echo 'table: ', $table->schema() === null ? '' : $table->schema() . '.', $table->name(), "\n";
}

foreach (sql_query_functions($query)->all() as $function) {
    echo 'function: ', $function->name(), "\n";
}
```

```text
table: customers
table: billing.refunds
table: countries
table: orders
function: sum
function: extract
function: now
```

Four tables, the same four the database reads.

[`sql_parse`](/documentation/dsl/pg_query/sql-parse) builds the tree of the query once, and [`sql_query_tables`](/documentation/dsl/pg_query/sql-query-tables) walks it.
[`sql_query_functions`](/documentation/dsl/pg_query/sql-query-functions) gives us every function call, so a report that calls `pg_sleep` or `pg_read_file` is easy to refuse.

## Allow only one SELECT statement

A report has to be one `SELECT`. No `DELETE`, and no second statement after a semicolon.

```php ignore
<?php

declare(strict_types=1);

use Flow\PostgreSql\AST\Nodes\Exception\InvalidStatementException;

use function Flow\PostgreSql\DSL\sql_to_limited_query;

require __DIR__ . '/vendor/autoload.php';

$reports = [
    "SELECT id, email FROM customers WHERE note = 'a; b'",
    'SELECT id FROM customers; DROP TABLE customers',
    'DELETE FROM customers RETURNING id',
];

foreach ($reports as $sql) {
    try {
        $limited = sql_to_limited_query($sql, limit: 1000);

        echo 'run:     ', $limited, "\n";
    } catch (InvalidStatementException) {
        echo 'refused: ', $sql, "\n";
    }
}
```

```text
run:     SELECT id, email FROM customers WHERE note = 'a; b' LIMIT 1000
refused: SELECT id FROM customers; DROP TABLE customers
refused: DELETE FROM customers RETURNING id
```

[`sql_to_limited_query`](/documentation/dsl/pg_query/sql-to-limited-query) takes exactly one read-only `SELECT`, and everything else ends with an exception.
The semicolon inside `'a; b'` is a part of a string, so the first report is still one statement.

It also adds the `LIMIT`, so a report never returns more than a thousand rows.

This check doesn't replace permissions. The database user of the report builder still gets read-only rights.

## Add LIMIT and OFFSET to any SQL query

The report page shows 25 rows and the number of pages. We don't ask the analysts to write that part.

```php ignore
<?php

declare(strict_types=1);

use function Flow\PostgreSql\DSL\{sql_format, sql_to_count_query, sql_to_paginated_query};

require __DIR__ . '/vendor/autoload.php';

$sql = 'SELECT c.email, sum(o.amount) AS revenue FROM customers c JOIN orders o ON o.customer_id = c.id GROUP BY c.email ORDER BY revenue DESC';

echo sql_format(sql_to_paginated_query($sql, limit: 25, offset: 50)), "\n\n";
echo sql_format(sql_to_count_query($sql)), "\n";
```

```text
SELECT c.email, sum(o.amount) AS revenue
FROM
    customers c
    JOIN orders o ON o.customer_id = c.id
GROUP BY c.email
ORDER BY revenue DESC
LIMIT 25
OFFSET 50

SELECT count(*)
FROM
    (
        SELECT c.email, sum(o.amount) AS revenue
        FROM
            customers c
            JOIN orders o ON o.customer_id = c.id
        GROUP BY c.email
    ) _count_subq
```

[`sql_to_paginated_query`](/documentation/dsl/pg_query/sql-to-paginated-query) puts the `LIMIT` and the `OFFSET` in the right place, also in a query with `WITH` or `UNION`.
[`sql_to_count_query`](/documentation/dsl/pg_query/sql-to-count-query) wraps the query and drops the `ORDER BY`, because the order doesn't change the count.
[`sql_format`](/documentation/dsl/pg_query/sql-format) is there only to make the output readable.

## Group the same queries from a log

The replica gets slow, and the log has thousands of queries that differ only by an id.

```php ignore
<?php

declare(strict_types=1);

use function Flow\PostgreSql\DSL\{sql_fingerprint, sql_normalize};

require __DIR__ . '/vendor/autoload.php';

$log = [
    "SELECT * FROM orders WHERE customer_id = 42 AND status = 'paid'",
    "select * from orders where customer_id = 7 and status = 'new'",
    "SELECT *\nFROM orders\nWHERE customer_id = 1337 AND status = 'refunded'",
    'SELECT * FROM customers WHERE id = 42',
];

$groups = [];

foreach ($log as $sql) {
    $fingerprint = sql_fingerprint($sql);
    $groups[$fingerprint]['query'] ??= sql_normalize($sql);
    $groups[$fingerprint]['calls'] = ($groups[$fingerprint]['calls'] ?? 0) + 1;
}

foreach ($groups as $fingerprint => $group) {
    printf("%s  %d calls  %s\n", $fingerprint, $group['calls'], $group['query']);
}
```

```text
0500a4d40cb83d75  3 calls  SELECT * FROM orders WHERE customer_id = $1 AND status = $2
00b9f719a46da6e3  1 calls  SELECT * FROM customers WHERE id = $1
```

[`sql_fingerprint`](/documentation/dsl/pg_query/sql-fingerprint) gives the same value to queries with the same shape. The values, the letter case and the line breaks don't count.
[`sql_normalize`](/documentation/dsl/pg_query/sql-normalize) replaces the values with `$1` and `$2`, so we can print one query for the whole group.

## Parse MySQL queries in PHP

The parser comes from PostgreSQL, so it reads the PostgreSQL dialect.
Most of plain SQL is the same in both databases, but a query with backticks or `LIMIT 5, 10` is not PostgreSQL:

```text
Flow\PostgreSql\Exception\ParserException: syntax error at or near "FROM"
```

For a MySQL application this guide ends here. A parser of one database can't check the queries of another one.

## How fast is a SQL parser in PHP

PHP 8.3 with the `protobuf` extension, the report from the beginning, ten thousand times:

| Code                               | Time   |
|------------------------------------|--------|
| The regex                          | 0.007s |
| `sql_parse` and `sql_query_tables` | 2.4s   |
| `sql_fingerprint`                  | 0.2s   |

The regex is much faster, and it's wrong.
One parse with the list of tables takes a quarter of a millisecond.

To check it on your machine, put the call in a loop:

```php ignore
$start = hrtime(true);

for ($i = 0; $i < 10_000; $i++) {
    sql_query_tables(sql_parse($sql))->all();
}

printf("%.2fs\n", (hrtime(true) - $start) / 1e9);
```
