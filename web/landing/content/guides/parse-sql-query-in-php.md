---
seo_title: Parse a SQL query in PHP with the PostgreSQL parser
seo_description: 'A regex finds seven tables in a query that reads four. Parse SQL in PHP with libpg_query, the parser of PostgreSQL: list the tables, allow only one SELECT, add LIMIT and OFFSET.'
group: SQL
actions: [Parse]
tags: [SQL, PostgreSQL]
problem: 'A regex finds tables that are not there'
proof_label: 'Tables found in one query'
proof_before: '7, 3 wrong'
proof_after: '4 of 4'
published: '2026-11-30'
updated: '2026-11-30'
---

# Parse a SQL query in PHP with the PostgreSQL parser

Let's say our application has a report builder. Analysts save their own SQL, and we run it on a PostgreSQL replica.
Before we run a query, we want to know which tables it reads, and that it's one `SELECT` and nothing else.

> The parser reads the PostgreSQL dialect. The scripts need the `pg_query` extension, so they run only on your machine, not in the playground.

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

The parser needs PHP 8.5 or newer and the `pg_query` extension, which we install with [PIE](https://github.com/php/pie).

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

[`sql_parse`](/documentation/api/namespace/flow.postgresql.dsl/#function_sql_parse) builds the tree of the query once, and [`sql_query_tables`](/documentation/api/namespace/flow.postgresql.dsl/#function_sql_query_tables) walks it.
[`sql_query_functions`](/documentation/api/namespace/flow.postgresql.dsl/#function_sql_query_functions) gives us every function call, so a report that calls `pg_sleep` or `pg_read_file` is easy to refuse.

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

[`sql_to_limited_query`](/documentation/api/namespace/flow.postgresql.dsl/#function_sql_to_limited_query) takes exactly one read-only `SELECT`, and everything else ends with an exception.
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

```sql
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

[`sql_to_paginated_query`](/documentation/api/namespace/flow.postgresql.dsl/#function_sql_to_paginated_query) puts the `LIMIT` and the `OFFSET` in the right place, also in a query with `WITH` or `UNION`.
[`sql_to_count_query`](/documentation/api/namespace/flow.postgresql.dsl/#function_sql_to_count_query) wraps the query and drops the `ORDER BY`, because the order doesn't change the count.
[`sql_format`](/documentation/api/namespace/flow.postgresql.dsl/#function_sql_format) is there only to make the output readable.

## Parse MySQL queries in PHP

The parser comes from PostgreSQL, so it reads the PostgreSQL dialect.
Most of plain SQL is the same in both databases, but a query with backticks or `LIMIT 5, 10` is not PostgreSQL:

```text
Flow\PostgreSql\Exception\ParserException: syntax error at or near "FROM"
```

For a MySQL application this guide ends here. A parser of one database can't check the queries of another one.

## How fast is a SQL parser in PHP

PHP 8.3 with the `protobuf` extension: `sql_parse` and `sql_query_tables` on the report from the beginning, ten thousand times, take 2.4s.

One parse with the list of tables takes a quarter of a millisecond, so a check before every report costs nothing we can notice.

To check it on your machine, put the call in a loop:

```php ignore
$start = hrtime(true);

for ($i = 0; $i < 10_000; $i++) {
    sql_query_tables(sql_parse($sql))->all();
}

printf("%.2fs\n", (hrtime(true) - $start) / 1e9);
```

## Where to go from here

To see which queries an application runs, and how long they take, read [trace SQL queries in PHP](/guides/trace-sql-queries-in-php).
In a Symfony application, see [find slow Doctrine queries in Symfony](/guides/find-slow-doctrine-queries-in-symfony).
