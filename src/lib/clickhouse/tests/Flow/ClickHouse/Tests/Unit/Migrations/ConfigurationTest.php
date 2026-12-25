<?php

declare(strict_types=1);

namespace Flow\ClickHouse\Tests\Unit\Migrations;

use Flow\ClickHouse\Migrations\Configuration;
use Flow\ClickHouse\Migrations\Lock\NoMigrationLock;
use Flow\ClickHouse\Migrations\Lock\TableMigrationLock;
use Flow\ClickHouse\Migrations\MigrationMode;
use Flow\ClickHouse\Tests\Double\ScriptedTransport;
use InvalidArgumentException;
use PHPUnit\Framework\Attributes\TestWith;
use PHPUnit\Framework\TestCase;

use function Flow\ClickHouse\DSL\clickhouse_catalog;
use function Flow\ClickHouse\DSL\clickhouse_client;
use function Flow\ClickHouse\DSL\clickhouse_exclude_exact;
use function Flow\ClickHouse\DSL\clickhouse_manual_catalog_provider;

final class ConfigurationTest extends TestCase
{
    public function test_custom_values(): void
    {
        $client = clickhouse_client(new ScriptedTransport());
        $provider = clickhouse_manual_catalog_provider(clickhouse_catalog([]));
        $policy = clickhouse_exclude_exact('orders');
        $lock = new NoMigrationLock();
        $configuration = new Configuration(
            client: $client,
            targetCatalogProvider: $provider,
            migrationsDirectory: '/app/migrations',
            migrationsNamespace: 'App\\Migrations',
            tableName: 'custom_migrations',
            tableDatabase: 'app',
            migrationFileName: 'up.php',
            rollbackFileName: 'down.php',
            generateRollback: false,
            exclusionPolicy: $policy,
            dropIfExists: true,
            attributes: ['tenant' => 42],
            mode: MigrationMode::STRICT_ORDER,
            lock: $lock,
        );

        static::assertSame($lock, $configuration->lock);
        static::assertSame($client, $configuration->client);
        static::assertSame($provider, $configuration->targetCatalogProvider);
        static::assertSame('/app/migrations', $configuration->migrationsDirectory);
        static::assertSame('App\\Migrations', $configuration->migrationsNamespace);
        static::assertSame('custom_migrations', $configuration->tableName);
        static::assertSame('app', $configuration->tableDatabase);
        static::assertSame('up.php', $configuration->migrationFileName);
        static::assertSame('down.php', $configuration->rollbackFileName);
        static::assertFalse($configuration->generateRollback);
        static::assertSame($policy, $configuration->exclusionPolicy);
        static::assertTrue($configuration->dropIfExists);
        static::assertSame(['tenant' => 42], $configuration->attributes);
        static::assertSame(MigrationMode::STRICT_ORDER, $configuration->mode);
    }

    #[TestWith(['../../outside.php'])]
    #[TestWith(['up\\migration.php'])]
    #[TestWith(['..'])]
    #[TestWith([''])]
    public function test_a_file_name_that_is_a_path(string $name): void
    {
        $messages = [];

        foreach (['migrationFileName', 'rollbackFileName'] as $argument) {
            try {
                new Configuration(...[
                    'client' => clickhouse_client(new ScriptedTransport()),
                    'targetCatalogProvider' => clickhouse_manual_catalog_provider(clickhouse_catalog([])),
                    'migrationsDirectory' => '/app/migrations',
                    'migrationsNamespace' => 'App\\Migrations',
                    $argument => $name,
                ]);
            } catch (InvalidArgumentException $exception) {
                $messages[] = $exception->getMessage();
            }
        }

        static::assertSame(
            [
                "\"{$name}\" is not a file name for a migration. Pass a name without a directory, for example migration.php.",
                "\"{$name}\" is not a file name for a migration. Pass a name without a directory, for example migration.php.",
            ],
            $messages,
        );
    }

    #[TestWith([''])]
    #[TestWith(['App; echo 1;'])]
    #[TestWith(['\\App'])]
    #[TestWith(['App\\'])]
    #[TestWith(['App\\1st'])]
    #[TestWith(["App\n"])]
    public function test_a_namespace_that_php_does_not_know(string $namespace): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessageIs(
            "\"{$namespace}\" is not a PHP namespace for migrations. Pass one like App\\Migrations, without a backslash at the start or the end.",
        );

        new Configuration(
            client: clickhouse_client(new ScriptedTransport()),
            targetCatalogProvider: clickhouse_manual_catalog_provider(clickhouse_catalog([])),
            migrationsDirectory: '/app/migrations',
            migrationsNamespace: $namespace,
        );
    }

    public function test_default_values(): void
    {
        $configuration = new Configuration(
            client: clickhouse_client(new ScriptedTransport()),
            targetCatalogProvider: clickhouse_manual_catalog_provider(clickhouse_catalog([])),
            migrationsDirectory: '/app/migrations',
            migrationsNamespace: 'App\\Migrations',
        );

        static::assertSame('flow_migrations', $configuration->tableName);
        static::assertNull($configuration->tableDatabase);
        static::assertSame('migration.php', $configuration->migrationFileName);
        static::assertSame('rollback.php', $configuration->rollbackFileName);
        static::assertTrue($configuration->generateRollback);
        static::assertNull($configuration->exclusionPolicy);
        static::assertFalse($configuration->dropIfExists);
        static::assertSame([], $configuration->attributes);
        static::assertSame(MigrationMode::ALL_PENDING, $configuration->mode);
        static::assertInstanceOf(TableMigrationLock::class, $configuration->lock);
    }
}
