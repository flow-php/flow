<?php

declare(strict_types=1);

namespace Flow\ClickHouse\Tests\Unit\Migrations;

use Flow\ClickHouse\Migrations\Configuration;
use Flow\ClickHouse\Migrations\MigrationsFactory;
use Flow\ClickHouse\Migrations\Version;
use Flow\ClickHouse\Schema\Catalog;
use Flow\ClickHouse\Schema\Exclusion\ExclusionPolicy;
use Flow\ClickHouse\Tests\Context\TemporaryDirectory;
use Flow\ClickHouse\Tests\Double\FakeMigrationRepository;
use Flow\ClickHouse\Tests\Double\ScriptedTransport;
use Flow\ClickHouse\Tests\Double\SpyMigrationGenerator;
use Flow\ClickHouse\Tests\Mother\AvailableMigrationMother;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;

use function array_column;
use function array_map;
use function Flow\ClickHouse\DSL\clickhouse_catalog;
use function Flow\ClickHouse\DSL\clickhouse_client;
use function Flow\ClickHouse\DSL\clickhouse_column;
use function Flow\ClickHouse\DSL\clickhouse_connection_params;
use function Flow\ClickHouse\DSL\clickhouse_database;
use function Flow\ClickHouse\DSL\clickhouse_exclude_starts_with;
use function Flow\ClickHouse\DSL\clickhouse_manual_catalog_provider;
use function Flow\ClickHouse\DSL\clickhouse_table;
use function iterator_to_array;

final class MigrationsFactoryTest extends TestCase
{
    protected ScriptedTransport $transport;

    protected function setUp(): void
    {
        $this->transport = new ScriptedTransport(clickhouse_connection_params(database: 'shop'));
    }

    public function configuration(
        string $directory = '/app/migrations',
        ?Catalog $target = null,
        ?string $tableDatabase = null,
        ?ExclusionPolicy $exclusionPolicy = null,
        bool $dropIfExists = false,
        bool $generateRollback = false,
    ): Configuration {
        return new Configuration(
            clickhouse_client($this->transport),
            clickhouse_manual_catalog_provider($target ?? clickhouse_catalog([clickhouse_database('shop')])),
            $directory,
            'App\\Migrations',
            tableDatabase: $tableDatabase,
            generateRollback: $generateRollback,
            exclusionPolicy: $exclusionPolicy,
            dropIfExists: $dropIfExists,
        );
    }

    /**
     * @param list<string> $databases
     * @param list<string> $tables of the first database
     */
    public function willReadCatalog(array $databases, array $tables): void
    {
        $this->transport->willStream([], array_map(static fn(string $name): array => ['name' => $name], $databases));

        foreach ($tables === []
            ? [[]]
            : [
                array_map(static fn(string $name): array => [
                    'name' => $name,
                    'engine' => 'MergeTree',
                    'engine_full' => 'MergeTree ORDER BY id',
                    'create_table_query' => "CREATE TABLE shop.{$name} (`id` UInt64) ENGINE = MergeTree ORDER BY id",
                    'sorting_key' => 'id',
                    'primary_key' => 'id',
                    'partition_key' => '',
                    'sampling_key' => '',
                    'comment' => '',
                    'as_select' => '',
                    'target_database' => '',
                    'target_table' => '',
                ], $tables),
                array_map(static fn(string $name): array => [
                    'table' => $name,
                    'name' => 'id',
                    'type' => 'UInt64',
                    'position' => '1',
                    'default_kind' => '',
                    'default_expression' => '',
                    'comment' => '',
                    'compression_codec' => '',
                ], $tables),
                [],
                [],
                [],
                [['name' => 'index_granularity', 'value' => '8192']],
            ] as $rows) {
            $this->transport->willStream([], $rows);
        }

        $this->transport->willStream([], []);
    }

    public function test_the_default_repository_and_generator_use_the_directory(): void
    {
        $directory = new TemporaryDirectory();

        try {
            $factory = new MigrationsFactory($this->configuration(
                $directory->path,
                clickhouse_catalog([clickhouse_database('shop', [clickhouse_table('orders', [
                    clickhouse_column('id', 'UInt64'),
                ])])]),
            ));
            $this->willReadCatalog(['shop'], []);
            $version = $factory->createDiffGenerator()->generate('add_orders')->version;

            static::assertMatchesRegularExpression('/^\d{14}$/', (string) $version);
            static::assertFileExists($directory->path . '/' . (string) $version . '_add_orders/migration.php');
            static::assertSame((string) $version, (string) $factory->createVersionResolver()->resolve('first'));

            $this->transport->willStream([], []);

            static::assertSame(
                ['add_orders'],
                array_column(iterator_to_array($factory->createMigrator()->status()), 'name'),
            );
        } finally {
            $directory->cleanUp();
        }
    }

    public function test_an_own_repository(): void
    {
        static::assertSame(
            '7',
            (string) new MigrationsFactory(
                $this->configuration('s3://bucket/migrations'),
                new FakeMigrationRepository(AvailableMigrationMother::withStatements('7')),
            )
                ->createVersionResolver()
                ->resolve('latest'),
        );
    }

    public function test_the_store_uses_the_table_of_the_configuration(): void
    {
        $this->transport->willStream([], []);

        static::assertFalse(
            new MigrationsFactory($this->configuration(tableDatabase: 'ops'))->createStore()->isInitialized(),
        );
        static::assertSame(
            ['database' => 'ops', 'table' => 'flow_migrations'],
            $this->transport->queries[0]['parameters'] ?? null,
        );
    }

    /**
     * @return iterable<string, array{null|string, null|ExclusionPolicy, bool, list<string>}>
     */
    public static function drops(): iterable
    {
        yield 'the tables of the migrations stay' => [
            null,
            null,
            false,
            ['DROP TABLE `shop`.`orders`', 'DROP TABLE `shop`.`tmp_a`'],
        ];
        yield 'an own policy and IF EXISTS' => [
            null,
            clickhouse_exclude_starts_with('tmp_'),
            true,
            ['DROP TABLE IF EXISTS `shop`.`orders`'],
        ];
        yield 'the tables of the migrations are in another database' => [
            'ops',
            clickhouse_exclude_starts_with('tmp_'),
            false,
            [
                'DROP TABLE `shop`.`flow_migrations`',
                'DROP TABLE `shop`.`flow_migrations_lock`',
                'DROP TABLE `shop`.`orders`',
            ],
        ];
    }

    /**
     * @param list<string> $statements
     */
    #[DataProvider('drops')]
    public function test_what_a_diff_drops(
        ?string $tableDatabase,
        ?ExclusionPolicy $exclusionPolicy,
        bool $dropIfExists,
        array $statements,
    ): void {
        $this->willReadCatalog(['shop'], ['flow_migrations', 'flow_migrations_lock', 'orders', 'tmp_a']);

        foreach ($statements as $_) {
            $this->transport->willStream([], []);
        }

        $files = new SpyMigrationGenerator(Version::fromString('1'));
        new MigrationsFactory($this->configuration(
            tableDatabase: $tableDatabase,
            exclusionPolicy: $exclusionPolicy,
            dropIfExists: $dropIfExists,
        ))->createDiffGenerator($files)->generate();

        static::assertSame([['name' => null, 'up' => $statements, 'down' => null]], $files->schemaMigrations);
    }

    public function test_only_the_databases_of_the_target_are_read(): void
    {
        $this->willReadCatalog(['ops', 'shop'], []);
        $files = new SpyMigrationGenerator(Version::fromString('1'));
        new MigrationsFactory($this->configuration(target: clickhouse_catalog([
            clickhouse_database('ops'),
            clickhouse_database('stats'),
        ])))
            ->createDiffGenerator($files)
            ->generate();

        static::assertSame(['CREATE DATABASE `stats`'], $files->schemaMigrations[0]['up'] ?? null);
        static::assertSame(['database' => 'ops'], $this->transport->queries[1]['parameters'] ?? null);
        static::assertCount(3, $this->transport->queries);
    }

    public function test_the_rollback_follows_the_configuration(): void
    {
        $this->willReadCatalog(['shop'], []);
        $this->transport->willStream([], []);
        $files = new SpyMigrationGenerator(Version::fromString('1'));
        new MigrationsFactory($this->configuration(
            target: clickhouse_catalog([clickhouse_database('shop', [clickhouse_table('orders', [
                clickhouse_column('id', 'UInt64'),
            ])])]),
            generateRollback: true,
        ))
            ->createDiffGenerator($files)
            ->generate();

        static::assertSame(['DROP TABLE `shop`.`orders`'], $files->schemaMigrations[0]['down'] ?? null);
    }
}
