# Migrations

[DOC_LINK:/documentation/components/libs/clickhouse.md]

[TOC]

A migration is a PHP file that changes the database. Write it by hand, or let the library write it from the difference
between the server and a [catalog](/documentation/components/libs/clickhouse/catalog.md).

## Configuration

```php
<?php

use Flow\ClickHouse\Migrations\{Configuration, MigrationsFactory};

use function Flow\ClickHouse\DSL\{
    clickhouse_catalog, clickhouse_client, clickhouse_column, clickhouse_connection_dsn, clickhouse_curl_transport,
    clickhouse_database, clickhouse_manual_catalog_provider, clickhouse_table, clickhouse_table_options
};

$client = clickhouse_client(clickhouse_curl_transport(
    clickhouse_connection_dsn('http://user:password@localhost:8123/analytics'),
));

$target = clickhouse_catalog([
    clickhouse_database('analytics', [
        clickhouse_table(
            'orders',
            [clickhouse_column('id', 'UInt64'), clickhouse_column('price', 'Decimal(18, 2)')],
            clickhouse_table_options(orderBy: ['id']),
        ),
    ]),
]);

$factory = new MigrationsFactory(new Configuration(
    client: $client,
    targetCatalogProvider: clickhouse_manual_catalog_provider($target),
    migrationsDirectory: __DIR__ . '/migrations',
    migrationsNamespace: 'App\\Migrations',
));
```

| Option              | Default                      | Description                                                                          |
|---------------------|------------------------------|--------------------------------------------------------------------------------------|
| `tableName`         | `flow_migrations`            | the table that stores the state of each version, without a dot                       |
| `tableDatabase`     | `null`                       | its database, which must exist. `null` is the database of the client                 |
| `migrationFileName` | `migration.php`              | the file of the way up                                                               |
| `rollbackFileName`  | `rollback.php`               | the file of the way back                                                             |
| `generateRollback`  | `true`                       | write the file of the way back too                                                   |
| `exclusionPolicy`   | `null`                       | objects that a diff leaves alone                                                     |
| `dropIfExists`      | `false`                      | write `IF EXISTS` in each generated DROP                                             |
| `attributes`        | `[]`                         | own values for migrations, read with `$context->attribute('name')`                   |
| `mode`              | `MigrationMode::ALL_PENDING` | `MigrationMode::STRICT_ORDER` refuses a pending version older than the last executed |
| `lock`              | `null`                       | an own `MigrationLock`. `null` is the [table lock](#lock)                            |

## Generate a Migration From a Diff

```php
<?php

$generated = $factory->createDiffGenerator()->generate('create_orders');

$generated->version;   // the Version, for $migrator->executeVersion()
$generated->migration; // the Path of migration.php
$generated->rollback;  // the Path of rollback.php, or null without a rollback
```

This writes two files:

```
migrations/
  20270104120000_create_orders/
    migration.php
    rollback.php
```

```php
<?php

declare(strict_types=1);

namespace App\Migrations;

use Flow\ClickHouse\Migrations\Migration;
use Flow\ClickHouse\Migrations\MigrationContext;

return new class implements Migration {
    public function migrate(MigrationContext $context): void
    {
        $context->client->execute(<<<'SQL'
            CREATE TABLE `analytics`.`orders` (`id` UInt64, `price` Decimal(18, 2)) ENGINE = MergeTree ORDER BY (id)
            SQL);
    }
};
```

Review each file before you run it. The catalog page lists
[what a diff generates and refuses](/documentation/components/libs/clickhouse/catalog.md#generated-statements).

- Without a difference, `generate()` throws `No changes detected between source and target catalog.` Pass
  `allowEmpty: true` to write the files anyway.
- `fromEmptySchema: true` writes the statements for every object of the target, without a look at the server. The
  migration creates the databases that are missing. The rollback drops the tables, views and functions, and leaves the
  databases. Without `fromEmptySchema`, the rollback drops a database that its migration created.
- `dropIfExists: true` overrides the configuration for one call.
- If a change has no safe way back, such as `Int32` to `Int64`, there is no `rollback.php`.
- A rollback drops the SQL functions that its migration created.
- A diff reads only the databases that the target names, so it never drops another one.

## Write a Migration by Hand

```php
<?php

use Flow\ClickHouse\Migrations\Configuration;
use Flow\ClickHouse\Migrations\Generator\FilesystemMigrationGenerator;
use Flow\ClickHouse\Migrations\VersionGenerator\TimestampVersionGenerator;

use function Flow\ClickHouse\DSL\clickhouse_manual_catalog_provider;
use function Flow\Filesystem\DSL\native_local_filesystem;

$configuration = new Configuration(
    client: $client,
    targetCatalogProvider: clickhouse_manual_catalog_provider($target),
    migrationsDirectory: __DIR__ . '/migrations_by_hand',
    migrationsNamespace: 'App\\Migrations',
);

$generator = new FilesystemMigrationGenerator(
    $configuration,
    new TimestampVersionGenerator(),
    native_local_filesystem(),
);

$generator->generateDataMigration('fill_prices')->migration; // the Path of migration.php
```

The files have a `// TODO: implement` where your code goes. Send one statement with each `execute()`:

```php
<?php

namespace App\Migrations;

use Flow\ClickHouse\Migrations\Migration;
use Flow\ClickHouse\Migrations\MigrationContext;

return new class implements Migration {
    public function migrate(MigrationContext $context): void
    {
        $context->client->execute('ALTER TABLE orders UPDATE price = 0 WHERE price < 0 SETTINGS mutations_sync = 2');
        $context->client->insert('orders', ['id', 'price'], [[1, '9.99']]);
    }
};
```

## Run Migrations

```php
<?php

$migrator = $factory->createMigrator();

foreach ($migrator->migrate() as $result) {
    echo $result->version, ': ', $result->error?->getMessage() ?? $result->executionTimeMs . ' ms', "\n";
}
```

`migrate()` stops at the first failed version and returns its error in the last result. If another run holds the lock or
an earlier version is unresolved, it throws. With `MigrationMode::STRICT_ORDER`, it also throws for a pending version
older than the last executed. All three are a `Flow\ClickHouse\Exception\MigrationException`.

## Dry Run

```php
<?php

foreach ($migrator->migrate(dryRun: true) as $result) {
    echo implode(";\n", $result->statements), "\n";
}
```

A dry run writes nothing. The server checks only the syntax, so a missing table or an unknown type passes. A migration
that reads its own change sees the old state.

## Status

```php
<?php

foreach ($migrator->status() as $status) {
    echo $status->version, ' ', $status->name, ' ', $status->state->value, "\n";
}

$migrator->status()->pending()->isEmpty(); // true after migrate()
```

| State         | Meaning                                                     |
|---------------|-------------------------------------------------------------|
| `PENDING`     | not executed, or rolled back                                |
| `EXECUTED`    | executed                                                    |
| `FAILED`      | failed, or started without an end. It blocks each later run |
| `UNAVAILABLE` | executed, but its files are gone                            |

## Roll Back

```php
<?php

use Flow\ClickHouse\Migrations\{Direction, VersionAlias};

// one version
$migrator->executeVersion($generated->version, Direction::DOWN);
$migrator->executeVersion($generated->version, Direction::UP);

// each version after this one
$migrator->migrate($factory->createVersionResolver()->resolve(VersionAlias::PREV));
```

`resolve()` also takes `FIRST`, `LATEST`, `NEXT` and a version as text. Without a `rollback.php`, the result has the
error `Migration "20270104120000" is irreversible and cannot be rolled back.`

## A Failed Migration

ClickHouse has no transactions, so the statements before a failure stay applied:

```
Migration "20270104120000" failed at statement 2: ...
Statement 1 is applied, and ClickHouse cannot roll it back.
Repair the database, then call $migrator->resolve() with PENDING to run it again, or with EXECUTED to go on.
```

Each later run throws `UnresolvedMigrationException`, which says what to repair:

```php
<?php

use Flow\ClickHouse\Exception\UnresolvedMigrationException;

try {
    $migrator->migrate();
} catch (UnresolvedMigrationException $e) {
    $e->version;           // the Version that failed
    $e->appliedStatements; // 1, the number of statements that are applied
    $e->error;             // the error text, or null for a version without an end
}
```

Repair the database, then resolve the version:

```php
use Flow\ClickHouse\Migrations\{MigrationState, Version};

// you removed the changes of the finished statements: run it again
$migrator->resolve(Version::fromString('20270104120000'), MigrationState::PENDING);

// you finished the changes by hand: go on
$migrator->resolve(Version::fromString('20270104120000'), MigrationState::EXECUTED);
```

A failed rollback throws the same exception, with `$e->direction` as `Direction::DOWN`:

```
The rollback of migration "20270104120000" failed at statement 2: ...
Statement 1 of the rollback is applied, and ClickHouse cannot roll it back.
Repair the database, then call $migrator->resolve() with EXECUTED to run the rollback again, or with PENDING if the migration is fully rolled back.
```

`PENDING` always means that the database is as before the migration. `EXECUTED` means that the migration is applied.

A process that was killed leaves a version without an end, which needs `resolve()` too.

## Lock

Only one run can change the database at a time. The default lock is the table `flow_migrations_lock`, next to the version
table. The second run throws `MigrationLockedException`, which names the host, the process and the start time of the
first one.

If a process was killed, its lock table stays. The error has the `DROP TABLE` statement that frees the lock.

The table lock works on one server and in a database with the engine `Replicated`. In another database of a cluster it
throws. There, pass an own lock. If only one process runs migrations, you can turn the lock off:

```php
<?php

use Flow\ClickHouse\Migrations\Configuration;
use Flow\ClickHouse\Migrations\Lock\NoMigrationLock;

use function Flow\ClickHouse\DSL\clickhouse_manual_catalog_provider;

$configuration = new Configuration(
    client: $client,
    targetCatalogProvider: clickhouse_manual_catalog_provider($target),
    migrationsDirectory: __DIR__ . '/migrations',
    migrationsNamespace: 'App\\Migrations',
    lock: new NoMigrationLock(),
);
```

If a cluster lists its hosts by the name of a load balancer, the table lock does not find the cluster and does not
throw. Use an own lock or a `Replicated` database there.

## Version Generators

`createDiffGenerator()` uses a timestamp. Pass a generator for another version:

```php
<?php

use Flow\ClickHouse\Migrations\Generator\FilesystemMigrationGenerator;
use Flow\ClickHouse\Migrations\Repository\FilesystemMigrationRepository;
use Flow\ClickHouse\Migrations\VersionGenerator\SequentialVersionGenerator;

use function Flow\Filesystem\DSL\{native_local_filesystem, path};

$repository = new FilesystemMigrationRepository(
    native_local_filesystem(),
    path($configuration->migrationsDirectory),
    $configuration,
);

$diffGenerator = $factory->createDiffGenerator(new FilesystemMigrationGenerator(
    $configuration,
    new SequentialVersionGenerator($factory->createStore(), $repository),
    native_local_filesystem(),
));
```

| Generator                    | Version                                                           |
|------------------------------|-------------------------------------------------------------------|
| `TimestampVersionGenerator`  | the time as `YmdHis`. The generator refuses a format with a `_`   |
| `SequentialVersionGenerator` | one above the highest version, with 5 digits: `00001`, `00002`    |
| `RandomHexVersionGenerator`  | 12 random hex digits. Versions do not run in the order of age     |

The version is the part of the directory name before the first `_`. Versions of digits are compared as numbers, so `9`
runs before `10`. They run before all other versions, which are compared as text.

To keep migrations in another place than files, implement `MigrationRepository` and pass it as the second argument of
`MigrationsFactory`.

## Replicated Tables

- In a database with another engine than `Replicated`, CREATE, DROP and RENAME of a table run on the connected server
  only. For the other servers, write them with `ON CLUSTER` in an own migration.
- A generated ALTER of a `Replicated*` table waits for all replicas. If one is stopped, it fails with code 341 after
  `replication_wait_for_inactive_replica_timeout`, 120 seconds by default.
- After code 341, the connected server has the change, and the replica gets it at its start. If it was the last
  statement, call `resolve()` with `EXECUTED`. If you run the version again, `ADD COLUMN` needs `IF NOT EXISTS`, else it
  fails with code 15.
- If the row of a version cannot be read back, the read probably reached another replica. Connect with
  `->withSettings(['select_sequential_consistency' => 1])`.
