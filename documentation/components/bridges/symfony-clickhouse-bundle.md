---
package: flow-php/symfony-clickhouse-bundle
---

# Symfony ClickHouse Bundle

This bundle registers clients of the [ClickHouse library](/documentation/components/libs/clickhouse.md) as Symfony
services and adds console commands for the database, for SQL and for migrations.

[PACKAGE_NAV]

[TOC]

## Installation

The [installation page](/documentation/installation/packages/symfony-clickhouse-bundle.md) has the Composer command.
Then register the bundle:

```php
<?php

// config/bundles.php
return [
    // ...
    Flow\Bridge\Symfony\ClickHouseBundle\FlowClickHouseBundle::class => ['all' => true],
];
```

## Quick Start

```yaml
# config/packages/flow_clickhouse.yaml
flow_clickhouse:
  connections:
    default:
      dsn: '%env(CLICKHOUSE_URL)%' # http://user:password@localhost:8123/analytics
```

```bash
bin/console flow:clickhouse:database:create
```

```php
<?php

namespace App\Report;

use Flow\ClickHouse\Client\Client;

final readonly class OrderReport
{
    public function __construct(private Client $client) {}

    public function total(): int
    {
        return $this->client->fetchScalarInt('SELECT count() FROM orders');
    }
}
```

The client opens the connection with its first query, not at the start of the application.

## Several Connections

```yaml
flow_clickhouse:
  connections:
    default:
      dsn: '%env(CLICKHOUSE_URL)%'
    reports:
      dsn: '%env(CLICKHOUSE_REPORTS_URL)%'
```

`Client` and `ConnectionParameters` are autowired from the first connection. Take the others by their service id:

```php
<?php

namespace App\Report;

use Flow\ClickHouse\Client\Client;
use Symfony\Component\DependencyInjection\Attribute\Autowire;

final readonly class ReportCopy
{
    public function __construct(
        private Client $client,
        #[Autowire(service: 'flow.clickhouse.reports.client')]
        private Client $reports,
    ) {}
}
```

| Service                                        | Class                  |
|------------------------------------------------|------------------------|
| `flow.clickhouse.<name>.client`                | `Client`               |
| `flow.clickhouse.<name>.connection_parameters` | `ConnectionParameters` |

## Configuration

### Parts of the DSN

Each of these keys replaces one part of the DSN. A key without a value, or with `null`, keeps the part of the DSN:

```yaml
flow_clickhouse:
  connections:
    default:
      dsn: '%env(CLICKHOUSE_URL)%'
      database: analytics
      host: clickhouse.example.com
      port: 8443
      user: app
      password: '%env(CLICKHOUSE_PASSWORD)%'
      database_suffix: '_dev' # the database is analytics_dev
```

For tests that run in parallel, give each process its own database:

```yaml
when@test:
  flow_clickhouse:
    connections:
      default:
        database_suffix: '_test%env(default::TEST_TOKEN)%'
```

### Transport

```yaml
flow_clickhouse:
  connections:
    default:
      dsn: '%env(CLICKHOUSE_NATIVE_URL)%' # clickhouse://user:password@localhost:9000/database
      transport: extension
```

| Value       | Description                                                       |
|-------------|-------------------------------------------------------------------|
| `curl`      | The default. The HTTP interface of the server                     |
| `extension` | The native protocol, through the PHP extension `clickhouse`       |

Install the extension with `pie install iliaal/php_clickhouse`. Without it, `transport: extension` stops the container
build with an error. The bundle refuses the keys of `curl` next to this transport. The database commands, the
profiler and the telemetry work with both transports.

The DSN and the transport must agree: `clickhouse://` or `clickhouses://` (TLS) for `extension`, `http://` or
`https://` for `curl`. If they do not agree, the container build stops with an error that names the connection.
For a DSN from `%env(...)%`, the error comes at the first use of the client.
`clickhouses://` is the convention of `flow-php/clickhouse`. The official clients write `?secure=true`.

### ClickHouse Settings

The client sends these settings with every query. They win over the settings of the DSN:

```yaml
flow_clickhouse:
  connections:
    default:
      dsn: '%env(CLICKHOUSE_URL)%'
      settings:
        max_execution_time: 60
        max_threads: 4
        optimize_read_in_order: 1
```

A value is a string or an integer. For a setting that is on or off, write `1` or `0`, not `true` or `false`.

### Timeouts, Compression, TLS and Proxy

```yaml
flow_clickhouse:
  connections:
    default:
      dsn: '%env(CLICKHOUSE_URL)%'
      curl:
        connect_timeout_ms: 1000
        timeout_ms: 60000
        compression: true
        proxy: 'http://proxy.example.com:3128'
        ca_info_path: '/etc/ssl/clickhouse-ca.pem'
        ssl_cert_path: '/etc/ssl/client.pem'
        ssl_key_path: '/etc/ssl/client.key'
        ssl_verify_peer: true
        ssl_verify_host: true
```

| Key                                  | Default | Description                                              |
|--------------------------------------|---------|----------------------------------------------------------|
| `connect_timeout_ms`                 | `5000`  | Time to open the connection                              |
| `timeout_ms`                         | `0`     | Time for the whole query with its result. `0` = no limit |
| `compression`                        | `false` | Ask the server for compressed results                    |
| `proxy`                              | none    | HTTP proxy. It must pass responses unchanged             |
| `ca_info_path`                       | system  | File with the certificate authorities                    |
| `ssl_cert_path`                      | none    | Client certificate                                       |
| `ssl_key_path`                       | none    | Key of the client certificate. It needs `ssl_cert_path`  |
| `ssl_verify_peer`, `ssl_verify_host` | `true`  | Turn the checks off only for a local server              |

### Values for Row Mappers

```yaml
flow_clickhouse:
  connections:
    default:
      dsn: '%env(CLICKHOUSE_URL)%'
      context:
        currency: EUR
        region: '%env(APP_REGION)%'
        prices: '@App\Price\PriceList' # a service
```

For a text that starts with `@`, write `@@`.

A [row mapper](/documentation/components/libs/clickhouse/client-mappers.md#your-own-mapper) reads them with
`$context->get('currency', type_string())`.

### Telemetry

This example uses the `Telemetry` service of the
[Symfony Telemetry Bundle](/documentation/components/bridges/symfony-telemetry-bundle.md):

```yaml
flow_clickhouse:
  connections:
    default:
      dsn: '%env(CLICKHOUSE_URL)%'
      telemetry:
        service_id: flow.telemetry
```

| Key                    | Default       | Description                                                          |
|------------------------|---------------|----------------------------------------------------------------------|
| `service_id`           | required      | Service id of a `Telemetry`                                          |
| `clock_service_id`     | `SystemClock` | Service id of a PSR-20 clock                                         |
| `trace_queries`        | `true`        | A span for each query                                                |
| `collect_metrics`      | `true`        | Histograms of the duration and the returned rows                     |
| `log_queries`          | `false`       | A debug log entry before each query                                  |
| `max_query_length`     | `1000`        | Longest query text in a signal, in bytes                             |
| `include_parameters`   | `false`       | Add parameter values and error messages. They can hold personal data |
| `max_parameters`       | `10`          | Largest number of parameters in a signal                             |
| `max_parameter_length` | `100`         | Longest parameter value, in bytes                                    |

The [telemetry page](/documentation/components/libs/clickhouse/client-telemetry.md#signals) of the library lists the
signals.

## Catalog Providers

A catalog provider describes the tables of the application as a
[catalog](/documentation/components/libs/clickhouse/catalog.md). The bundle merges all providers into one catalog, and
every client gets it.

### Attribute

```php
<?php

namespace App\Database;

use Flow\Bridge\Symfony\ClickHouseBundle\Attribute\AsCatalogProvider;
use Flow\ClickHouse\Schema\Catalog;
use Flow\ClickHouse\Schema\CatalogProvider;

use function Flow\ClickHouse\DSL\{
    clickhouse_catalog, clickhouse_column, clickhouse_database, clickhouse_table, clickhouse_table_options
};

#[AsCatalogProvider]
final readonly class OrdersCatalogProvider implements CatalogProvider
{
    public function get(): Catalog
    {
        return clickhouse_catalog([
            clickhouse_database('analytics', [
                clickhouse_table('orders', [
                    clickhouse_column('id', 'UInt64'),
                    clickhouse_column('price', 'Decimal(18, 2)'),
                ], clickhouse_table_options(orderBy: ['id'])),
            ]),
        ]);
    }
}
```

The class must be a service with `autoconfigure: true`, as in the default `config/services.yaml` of Symfony.

### Service Id

```yaml
flow_clickhouse:
  catalog_providers:
    - catalog_provider_id: app.my_catalog_provider
```

### YAML

```yaml
flow_clickhouse:
  catalog_providers:
    - catalog:
        databases:
          - name: analytics
            tables:
              - name: visits
                columns:
                  - { name: id, type: UInt64 }
                  - { name: created_at, type: DateTime }
                options:
                  engine: MergeTree
                  order_by: [id]
```

`Catalog::normalize()` gives an existing catalog in this form.

### A Provider That Reads a Server

Every client of the bundle needs the catalog, so a provider cannot use one of them. The container fails with
`Circular reference detected for service "flow.clickhouse.default.client"`. Build a client for the provider:

```php
<?php

namespace App\Database;

use Flow\Bridge\Symfony\ClickHouseBundle\Attribute\AsCatalogProvider;
use Flow\ClickHouse\Schema\Catalog;
use Flow\ClickHouse\Schema\CatalogProvider;
use Symfony\Component\DependencyInjection\Attribute\Autowire;

use function Flow\ClickHouse\DSL\{
    clickhouse_client, clickhouse_client_catalog_provider, clickhouse_connection_dsn, clickhouse_curl_transport
};

#[AsCatalogProvider]
final readonly class ServerCatalogProvider implements CatalogProvider
{
    public function __construct(
        #[Autowire(env: 'CLICKHOUSE_URL')]
        private string $dsn,
    ) {}

    public function get(): Catalog
    {
        return clickhouse_client_catalog_provider(
            clickhouse_client(clickhouse_curl_transport(clickhouse_connection_dsn($this->dsn))),
        )->get();
    }
}
```

This provider asks the server as soon as the container creates the first client.

## Migrations

[Migrations](/documentation/components/libs/clickhouse/migrations.md) are off by default. They compare the server with
the catalog of the [providers](#catalog-providers):

```yaml
flow_clickhouse:
  connections:
    default:
      dsn: '%env(CLICKHOUSE_URL)%'
  migrations:
    enabled: true
```

Without a catalog provider, the container does not build.

All keys with their defaults:

```yaml
flow_clickhouse:
  migrations:
    enabled: true
    connection: ~ # the first connection
    directory: '%kernel.project_dir%/migrations'
    namespace: 'App\Migrations'
    table_name: flow_migrations
    table_database: ~ # the database of the connection
    migration_file_name: migration.php
    rollback_file_name: rollback.php
    generate_rollback: true
    drop_if_exists: false
    mode: all_pending
    lock:
      type: table
      timeout: 300
    context: {}
    exclude: []
```

| Key                 | Description                                                                              |
|---------------------|------------------------------------------------------------------------------------------|
| `connection`        | Name of the connection that all migrations use                                           |
| `table_name`        | Table that stores the state of each version                                              |
| `table_database`    | Database of that table. It must exist                                                    |
| `generate_rollback` | Write a rollback file next to each migration                                             |
| `drop_if_exists`    | Write `IF EXISTS` into the DROP statements of a diff                                     |
| `mode`              | `strict_order` refuses to run a pending version that is older than the last executed one |
| `lock`              | [Stops two runs at the same time](#lock)                                                 |
| `context`           | [Values and services for migrations](#services-in-a-migration)                           |
| `exclude`           | [Objects that a diff leaves out](#excluding-objects)                                     |

With `enabled: true`, the bundle registers the migration services once, for `migrations.connection`, or for the first
connection without it. You can inject `Migrator`, `VersionResolver`, `MigrationGenerator`, `DiffMigrationGenerator`,
`MigrationStore`, `MigrationRepository` and `Configuration` by type-hint.

The bundle has no Messenger transport, no cache adapter, no session handler and no `test_transaction_rollback`, which
the PostgreSQL bundle has.

### Migration Workflow

Change a catalog provider, then write the difference to a file:

```
$ bin/console flow:clickhouse:migrations:diff create_orders

 [OK] Generated migration: 20270104120000

 ----------- -------------------------------------------------------------
  File        Path
 ----------- -------------------------------------------------------------
  Migration   /app/migrations/20270104120000_create_orders/migration.php
  Rollback    /app/migrations/20270104120000_create_orders/rollback.php
 ----------- -------------------------------------------------------------
```

Review the file, print its statements, then run it:

```bash
bin/console flow:clickhouse:migrations:migrate --dry-run
bin/console flow:clickhouse:migrations:migrate
```

```
 ----------- ---------------- -------- ------
  Direction   Version          Result   Time
 ----------- ---------------- -------- ------
  UP          20270104120000   OK       6ms
 ----------- ---------------- -------- ------

 [OK] 1 migration(s) executed in 6ms.
```

`migrate` and `execute` ask before they run. In a deployment, add `--no-interaction`.

For a migration that you write by hand, create the two files with `generate`:

```bash
bin/console flow:clickhouse:migrations:generate add_index
```

To roll back:

```bash
# the last version
bin/console flow:clickhouse:migrations:migrate prev

# one version
bin/console flow:clickhouse:migrations:execute 20270104120000 --down
```

### A Failed Migration

ClickHouse has no transactions, so the statements before a failure stay applied. `migrate` exits with 1:

```
 [ERROR] Migration "20270105090000" failed at statement 2: ClickHouse refused
         the query (code 50): Unknown data type family: Nope. (UNKNOWN_TYPE)
         (version 26.8.74.6 (official build)). Query: CREATE TABLE broken (id
         Nope) ENGINE = MergeTree ORDER BY id
         Statement 1 is applied, and ClickHouse cannot roll it back.

 ! [NOTE] Repair the database, then run one of:

   bin/console flow:clickhouse:migrations:resolve 20270105090000 --pending    (run it again)
   bin/console flow:clickhouse:migrations:resolve 20270105090000 --executed   (go on)
```

Until you resolve the version, each `migrate` prints this error and runs nothing.

For a failed rollback, the two commands change their meaning:

```
   bin/console flow:clickhouse:migrations:resolve 20270105090000 --executed   (run the rollback again)
   bin/console flow:clickhouse:migrations:resolve 20270105090000 --pending    (the migration is rolled back)
```

1. Repair the database. Remove the changes of the finished statements, or finish the migration by hand.
2. If you removed the changes, correct the file and run the migration again:

   ```
   $ bin/console flow:clickhouse:migrations:resolve 20270105090000 --pending

    [OK] Migration 20270105090000 is pending again. Run flow:clickhouse:migrations:migrate.

   $ bin/console flow:clickhouse:migrations:migrate
   ```

3. If you finished it by hand, run `resolve` with `--executed`:

   ```
   $ bin/console flow:clickhouse:migrations:resolve 20270105090000 --executed

    [OK] Migration 20270105090000 counts as executed.
   ```

A process that was killed leaves a version without an end, which needs `resolve` too.

### Lock

If another process runs migrations, `migrate` waits `timeout` seconds. `execute` and `resolve` fail at once:

```
 [ERROR] Another process holds the migration lock: web-1, process 4711, since 2027-01-04 12:00:00
         UTC. If it does not run any more: DROP TABLE `analytics`.`flow_migrations_lock`.
```

| Type      | Lock                                                      | Other keys                                                       |
|-----------|-----------------------------------------------------------|------------------------------------------------------------------|
| `table`   | a table in ClickHouse, next to the migrations table       | `timeout`                                                        |
| `symfony` | [Symfony Lock](https://symfony.com/doc/current/lock.html) | `timeout`, `ttl` (`3600`), `factory_service_id` (`lock.factory`) |
| `service` | your own service                                          | `timeout`, `service_id`                                          |
| `none`    | no lock                                                   | none                                                             |

Your own service implements `Flow\ClickHouse\Migrations\Lock\MigrationLock`.

The `table` lock works on one server and in a database with the engine `Replicated`. In another database of a cluster it
throws. There, use `symfony` with a store that all servers share:

```yaml
flow_clickhouse:
  migrations:
    enabled: true
    lock:
      type: symfony
      ttl: 7200 # seconds, longer than the longest run
```

If a cluster lists its hosts by the name of a load balancer, the `table` lock does not find the cluster and does not
throw. Use `symfony` or a `Replicated` database there.

### Services in a Migration

```yaml
flow_clickhouse:
  migrations:
    enabled: true
    context:
      currency: EUR
      prices: '@App\Price\PriceList' # a service
```

```php
<?php

namespace App\Migrations;

use Flow\ClickHouse\Migrations\Migration;
use Flow\ClickHouse\Migrations\MigrationContext;

return new class implements Migration {
    public function migrate(MigrationContext $context): void
    {
        $context->attribute('currency'); // 'EUR'
        $context->attribute('prices');   // the PriceList service
    }
};
```

For a text that starts with `@`, write `@@`. The service container is in the attribute
`FlowClickHouseBundle::SERVICE_CONTAINER`.

### Excluding Objects

A diff drops tables that the catalog does not have. Leave out those of other applications:

```yaml
flow_clickhouse:
  migrations:
    enabled: true
    exclude:
      - { table: audit_log }
      - { starts_with: tmp_ }
      - { ends_with: _backup, type: view }
      - { pattern: '/^import_\d+$/', for_database: analytics }
      - { database: reports }
```

| Key           | Leaves out                                                                       |
|---------------|----------------------------------------------------------------------------------|
| `database`    | a database with all its objects                                                  |
| `table`       | a table with this name                                                           |
| `exact`       | each object with this name                                                       |
| `starts_with` | names that start with this text                                                  |
| `ends_with`   | names that end with this text                                                    |
| `pattern`     | names that match a regular expression                                            |
| `policy_id`   | what the service, a `Flow\ClickHouse\Schema\Exclusion\ExclusionPolicy`, excludes |

An entry has exactly one of these keys. `type` (`table`, `view`, `materialized_view` or `function`) and `for_database`
limit it to one type and to one database. They cannot stand next to `database`.

## Profiler

```bash
composer require --dev symfony/web-profiler-bundle
```

With the web profiler bundle and `kernel.debug`, the bundle adds two panels to the Symfony profiler. The values below
are the defaults:

```yaml
flow_clickhouse:
  profiler:
    enabled: ~
    include_parameters: true
    max_queries: 1000
    max_query_length: 1000
    max_retained_parameters: 100
    migrations: true
  connections:
    default:
      dsn: '%env(CLICKHOUSE_URL)%'
    reports:
      dsn: '%env(CLICKHOUSE_REPORTS_URL)%'
      profiler: false # not recorded
```

| Key                       | Default | Description                                                                         |
|---------------------------|---------|-------------------------------------------------------------------------------------|
| `enabled`                 | `null`  | `null`: automatic, see above. `true` or `false` forces it                           |
| `include_parameters`      | `true`  | Keep parameter values and error messages. They can hold personal data               |
| `max_queries`             | `1000`  | Queries kept for one request. The oldest one is dropped first                       |
| `max_query_length`        | `1000`  | Longest statement, in bytes. A longer one is cut                                    |
| `max_retained_parameters` | `100`   | A query with more parameters keeps none of them                                     |
| `migrations`              | `true`  | Show the migrations panel. It reads the migration state on each profiled request    |

Without the web profiler bundle, `enabled: true` stops the container build with an error.

| Panel                 | Shows                                                                                         |
|-----------------------|-----------------------------------------------------------------------------------------------|
| Flow ClickHouse       | Each request to the server: statement, parameters, rows, duration, caller, duplicates, errors |
| ClickHouse Migrations | Executed, failed, pending and unavailable versions, the error of a failed version             |

An insert shows as `INSERT INTO <table> (<columns>)` without row values. The migrations panel needs
`migrations.enabled: true`, and it creates no table.

"Explain query" runs `EXPLAIN json = 1, indexes = 1` with the recorded parameters. It never runs the query itself. The
panel does not offer it for:

- a statement that is not a `SELECT` or a `WITH`
- a failed query
- a statement that was cut (`max_query_length`)
- a query without its parameters (`include_parameters: false`, `max_retained_parameters`)
- a query with a date object as a parameter, because the panel keeps only its text. An enum and a `Stringable` work

With `include_parameters: false`, a failed query shows the class of the error and the code of the server, not the
message.

## Console Commands

| Command                                 | Description                                          |
|-----------------------------------------|------------------------------------------------------|
| `flow:clickhouse:database:create`       | Create the database of the connection                |
| `flow:clickhouse:database:drop`         | Drop the database of the connection                  |
| `flow:clickhouse:sql:run`               | Run one SQL statement                                |
| `flow:clickhouse:sql:format`            | Format SQL with the server                           |
| `flow:clickhouse:migrations:diff`       | Write a migration from the difference to the catalog |
| `flow:clickhouse:migrations:generate`   | Write an empty migration                             |
| `flow:clickhouse:migrations:migrate`    | Run or roll back migrations up to a version          |
| `flow:clickhouse:migrations:execute`    | Run or roll back one migration                       |
| `flow:clickhouse:migrations:resolve`    | Unblock the migrations after a failed one            |
| `flow:clickhouse:migrations:status`     | Count the migrations by state                        |
| `flow:clickhouse:migrations:list`       | List the migrations                                  |
| `flow:clickhouse:migrations:current`    | Show the last executed version                       |
| `flow:clickhouse:migrations:latest`     | Show the newest versions                             |
| `flow:clickhouse:migrations:up-to-date` | Exit code 1 for a pending or failed migration        |

The `database` and `sql` commands use the first connection. For another one, add `--connection=reports` or
`-c reports`. The `migrations` commands exist only with `migrations.enabled: true` and use `migrations.connection`.

### Migration Commands

| Command    | Argument or option          | Description                                                                |
|------------|-----------------------------|----------------------------------------------------------------------------|
| `diff`     | `name`                      | Name of the migration, optional                                            |
|            | `--allow-empty-diff`        | Write the files without a difference too. Else, the command exits with 1   |
|            | `--from-empty-schema`       | For an empty server. Creates the missing databases, a rollback leaves them |
|            | `--drop-if-exists`          | As `drop_if_exists: true`, for this run                                    |
| `generate` | `name`                      | Name of the migration, optional                                            |
| `migrate`  | `version`                   | `latest` (default), `first`, `prev`, `next` or a version                   |
|            | `--dry-run`                 | Print the statements and change nothing. The server checks only the syntax |
| `execute`  | `version`                   | Required                                                                   |
|            | `--up` (default), `--down`  | Run the migration or its rollback                                          |
|            | `--dry-run`                 | As for `migrate`                                                           |
| `resolve`  | `version`                   | Required                                                                   |
|            | `--pending` or `--executed` | Run it again, or go on                                                     |

```
$ bin/console flow:clickhouse:migrations:status

Migration Status
================

 ------------------ ---
  Total migrations   2
  Executed           1
  Pending            1
  Failed             0
  Unavailable        0
 ------------------ ---

 [WARNING] 1 migration(s) pending. Run flow:clickhouse:migrations:migrate to execute.
```

`Unavailable` counts executed versions whose files are gone.

```
$ bin/console flow:clickhouse:migrations:list

Migrations
==========

 ---------- ---------------- --------------- ---------------------
  Status     Version          Name            Executed at
 ---------- ---------------- --------------- ---------------------
  EXECUTED   20270104120000   create_orders   2027-01-04 12:01:10
  PENDING    20270105090000   add_index       -
 ---------- ---------------- --------------- ---------------------

   1 executed, 1 pending, 0 failed

$ bin/console flow:clickhouse:migrations:current

Current Migration
=================

 ---------------- ---------------------
  Version          20270104120000
  Executed at      2027-01-04 12:01:10
  Execution time   6ms
  Executed         1
  Unavailable      0
 ---------------- ---------------------

$ bin/console flow:clickhouse:migrations:up-to-date

 [ERROR] Out of date! 1 pending and 0 failed migration(s).

 --------- ---------------- -----------
  Status    Version          Name
 --------- ---------------- -----------
  PENDING   20270105090000   add_index
 --------- ---------------- -----------

   Run flow:clickhouse:migrations:migrate to execute them.
```

### Database

```
$ bin/console flow:clickhouse:database:create
Database "analytics" created successfully.

$ bin/console flow:clickhouse:database:create --if-not-exists
Database "analytics" already exists.

$ bin/console flow:clickhouse:database:drop --force
Database "analytics" dropped successfully.

$ bin/console flow:clickhouse:database:drop --force --if-exists
Database "analytics" does not exist.
```

- Without `--if-not-exists`, `database:create` fails for a database that exists.
- Without `--if-exists`, `database:drop` fails for a database that does not exist.
- Without `--force`, `database:drop` drops nothing and fails.

### Running SQL

```
$ bin/console flow:clickhouse:sql:run "CREATE TABLE orders (id UInt64, price Decimal(18, 2)) ORDER BY id"
Done.

$ bin/console flow:clickhouse:sql:run "INSERT INTO orders VALUES (1, 9.99), (2, 19.99)"
2 row(s) written.

$ bin/console flow:clickhouse:sql:run "SELECT id, price FROM orders ORDER BY id"
id	price
--------------------------------------------------------------------------------
1	9.99
2	19.99

2 row(s) returned.
```

The command chooses the output format, so it refuses a query that ends with a `FORMAT` clause.

### Formatting SQL

```
$ bin/console flow:clickhouse:sql:format "select id,price from orders where price>10"
SELECT
    id,
    price
FROM orders
WHERE price > 10

$ bin/console flow:clickhouse:sql:format "select 1; select 2"
SELECT 1;

SELECT 2
```

```bash
# print the formatted files
bin/console flow:clickhouse:sql:format --path=sql

# write them back
bin/console flow:clickhouse:sql:format --path="sql/*.sql" --write --trailing-newline

# exit code 1 for a file that is not formatted, for example in CI
bin/console flow:clickhouse:sql:format --path=sql --check
```

| Option               | Description                                                    |
|----------------------|----------------------------------------------------------------|
| `--path`, `-p`       | A file, a directory with its subdirectories, or a glob pattern |
| `--write`, `-w`      | Write the formatted SQL back to the files                      |
| `--check`            | Exit code 1 for SQL that is not formatted. No file changes     |
| `--no-pretty-print`  | Format each statement into one line                            |
| `--trailing-newline` | Add a newline at the end                                       |

- The server formats the SQL, so the command needs a connection. The database does not have to exist.
- The server removes comments and the data of an `INSERT`. The command refuses such SQL and does not change the file.
- A file can have several statements with `;` between them. The command writes one empty line between two statements.
- A statement has 131072 bytes at most.
- If `--path` finds no `.sql` file, the exit code is 1.
- The server decides the layout. There is no option for the indent or the line length.
