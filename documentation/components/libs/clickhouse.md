---
package: flow-php/clickhouse
---

# ClickHouse

[PACKAGE_NAV]

[TOC]

## Overview

A ClickHouse client, a catalog that describes the databases of a server as PHP values, and migrations. The client uses
HTTP or the [native protocol](/documentation/components/libs/clickhouse/client-connection.md#native-protocol).

```php
<?php

use function Flow\ClickHouse\DSL\{
    clickhouse_client, clickhouse_column, clickhouse_connection_dsn, clickhouse_curl_transport, clickhouse_table,
    clickhouse_table_options
};

$client = clickhouse_client(clickhouse_curl_transport(
    clickhouse_connection_dsn('http://user:password@localhost:8123/analytics'),
));

// one table of the database "analytics"
$client->execute(clickhouse_table(
    'visits',
    [clickhouse_column('id', 'UInt32'), clickhouse_column('page', 'String')],
    clickhouse_table_options(orderBy: ['id']),
)->toSql());

$client->insert('visits', ['id', 'page'], [[1, '/'], [2, '/docs']]);

$client->fetchAll('SELECT id, page FROM visits WHERE id > {id:UInt32}', ['id' => 1]);
// [['id' => 2, 'page' => '/docs']]
```

Write a migration from the difference between the server and a catalog, and run it:

```php
<?php

use Flow\ClickHouse\Migrations\{Configuration, MigrationsFactory};

use function Flow\ClickHouse\DSL\{
    clickhouse_catalog, clickhouse_column, clickhouse_database, clickhouse_manual_catalog_provider, clickhouse_table,
    clickhouse_table_options
};

$visits = clickhouse_table(
    'visits',
    [
        clickhouse_column('id', 'UInt32'),
        clickhouse_column('page', 'String'),
        clickhouse_column('country', 'LowCardinality(String)'),
    ],
    clickhouse_table_options(orderBy: ['id']),
);

$factory = new MigrationsFactory(new Configuration(
    client: $client,
    targetCatalogProvider: clickhouse_manual_catalog_provider(
        clickhouse_catalog([clickhouse_database('analytics', [$visits])]),
    ),
    migrationsDirectory: __DIR__ . '/migrations',
    migrationsNamespace: 'App\\Migrations',
));

$factory->createDiffGenerator()->generate('add_country');
$factory->createMigrator()->migrate();
```

## Use Case Navigator

| I want to...                                     | Go to                                                                                  |
|--------------------------------------------------|----------------------------------------------------------------------------------------|
| Connect, set timeouts, TLS or a proxy            | [Connection](/documentation/components/libs/clickhouse/client-connection.md)           |
| Read rows, bind parameters, insert rows          | [Fetching and Inserting](/documentation/components/libs/clickhouse/client-fetching.md) |
| Read rows as objects                             | [Row Mappers](/documentation/components/libs/clickhouse/client-mappers.md)             |
| Know which PHP type a ClickHouse type becomes    | [Types](/documentation/components/libs/clickhouse/client-types.md)                     |
| Trace queries                                    | [Telemetry](/documentation/components/libs/clickhouse/client-telemetry.md)             |
| Describe or read tables, views and SQL functions | [Catalog](/documentation/components/libs/clickhouse/catalog.md)                        |
| Compare a catalog with a server                  | [Schema Diff](/documentation/components/libs/clickhouse/catalog.md#schema-diff)        |
| Generate, run and roll back migrations           | [Migrations](/documentation/components/libs/clickhouse/migrations.md)                  |
| Load a table from a Flow pipeline                | [ClickHouse Adapter](/documentation/components/adapters/clickhouse.md)                 |

## Requirements

- PHP 8.5+
- `ext-curl`

For the installation instructions, read the [installation page](/documentation/installation/packages/clickhouse.md).
