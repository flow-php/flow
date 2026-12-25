<?php

declare(strict_types=1);

namespace Flow\ClickHouse\Tests\Mother;

use Flow\ClickHouse\Client\Transport;
use Flow\ClickHouse\Migrations\Configuration;

use function Flow\ClickHouse\DSL\clickhouse_catalog;
use function Flow\ClickHouse\DSL\clickhouse_client;
use function Flow\ClickHouse\DSL\clickhouse_manual_catalog_provider;

final class ConfigurationMother
{
    public static function on(
        Transport $transport,
        string $tableName = 'flow_migrations',
        ?string $tableDatabase = null,
    ): Configuration {
        return new Configuration(
            clickhouse_client($transport),
            clickhouse_manual_catalog_provider(clickhouse_catalog([])),
            '/app/migrations',
            'App\\Migrations',
            tableName: $tableName,
            tableDatabase: $tableDatabase,
        );
    }
}
