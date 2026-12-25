<?php

declare(strict_types=1);

namespace Flow\ClickHouse\Tests\Integration\Migrations;

use Flow\ClickHouse\Exception\MigrationException;
use Flow\ClickHouse\Migrations\Configuration;
use Flow\ClickHouse\Migrations\Direction;
use Flow\ClickHouse\Migrations\Generator\FilesystemMigrationGenerator;
use Flow\ClickHouse\Migrations\MigrationsFactory;
use Flow\ClickHouse\Migrations\Version;
use Flow\ClickHouse\Migrations\VersionGenerator\TimestampVersionGenerator;
use Flow\ClickHouse\Schema\Database;
use Flow\ClickHouse\Tests\Context\MigrationDatabaseContext;
use Flow\ClickHouse\Tests\Context\TemporaryDirectory;
use PHPUnit\Framework\TestCase;

use function array_column;
use function Flow\ClickHouse\DSL\clickhouse_catalog;
use function Flow\ClickHouse\DSL\clickhouse_column;
use function Flow\ClickHouse\DSL\clickhouse_database;
use function Flow\ClickHouse\DSL\clickhouse_manual_catalog_provider;
use function Flow\ClickHouse\DSL\clickhouse_materialized_view;
use function Flow\ClickHouse\DSL\clickhouse_sql_function;
use function Flow\ClickHouse\DSL\clickhouse_table;
use function Flow\ClickHouse\DSL\clickhouse_table_options;
use function Flow\ClickHouse\DSL\clickhouse_view;
use function Flow\Filesystem\DSL\native_local_filesystem;

final class DiffMigrationTest extends TestCase
{
    private const string DATABASE = 'flow_diff_migration_test';

    protected MigrationDatabaseContext $context;

    protected TemporaryDirectory $directory;

    protected function setUp(): void
    {
        $this->context = new MigrationDatabaseContext(self::DATABASE);
        $this->context->create();
        $this->directory = new TemporaryDirectory();
    }

    protected function tearDown(): void
    {
        $this->directory->cleanUp();
        $this->context->drop();
    }

    public function configuration(Database $target): Configuration
    {
        return new Configuration(
            $this->context->client,
            clickhouse_manual_catalog_provider(clickhouse_catalog([$target])),
            $this->directory->path,
            'App\\Migrations',
        );
    }

    public function generate(Configuration $configuration, string $version, bool $fromEmptySchema = false): void
    {
        new MigrationsFactory($configuration)
            ->createDiffGenerator(
                new FilesystemMigrationGenerator(
                    $configuration,
                    // a format of digits only is a fixed version
                    new TimestampVersionGenerator($version),
                    native_local_filesystem(),
                ),
            )
            ->generate('change', fromEmptySchema: $fromEmptySchema);
    }

    public function test_from_an_empty_database_to_no_changes(): void
    {
        $id = clickhouse_column('id', 'UInt64');
        $options = clickhouse_table_options(orderBy: ['id']);
        $factory = new MigrationsFactory($this->configuration(clickhouse_database(
            self::DATABASE,
            [clickhouse_table('orders', [$id], $options), clickhouse_table('customers', [$id], $options)],
            [clickhouse_view('order_ids', 'SELECT id FROM ' . self::DATABASE . '.orders')],
        )));
        $factory->createDiffGenerator()->generate('initial');
        $dryRun = $factory->createMigrator()->migrate(dryRun: true);

        static::assertSame([null], array_column($dryRun, 'error'));
        static::assertCount(3, $dryRun[0]->statements);
        static::assertSame([], $this->context->tables());

        $results = $factory->createMigrator()->migrate();

        static::assertSame([null], array_column($results, 'error'));
        static::assertSame($dryRun[0]->statements, $results[0]->statements);
        static::assertSame(['customers', 'flow_migrations', 'order_ids', 'orders'], $this->context->tables());

        $this->expectException(MigrationException::class);
        $this->expectExceptionMessageIs('No changes detected between source and target catalog.');

        $factory->createDiffGenerator()->generate('again');
    }

    public function test_from_an_empty_schema_runs_and_goes_back_next_to_the_version_table(): void
    {
        $configuration = $this->configuration(clickhouse_database(
            self::DATABASE,
            [
                clickhouse_table(
                    'orders',
                    [clickhouse_column('id', 'UInt64')],
                    clickhouse_table_options(orderBy: ['id']),
                ),
                clickhouse_table(
                    'copies',
                    [clickhouse_column('id', 'UInt64')],
                    clickhouse_table_options(orderBy: ['id']),
                ),
            ],
            [clickhouse_view('order_ids', 'SELECT id FROM ' . self::DATABASE . '.orders')],
            [clickhouse_materialized_view('copy', 'copies', 'SELECT id FROM ' . self::DATABASE . '.orders')],
        ));
        $factory = new MigrationsFactory($configuration);
        $factory->createStore()->initialize();
        $this->generate($configuration, '1', fromEmptySchema: true);
        $migrator = $factory->createMigrator();

        static::assertSame([null], array_column($migrator->migrate(), 'error'));
        static::assertSame(['copies', 'copy', 'flow_migrations', 'order_ids', 'orders'], $this->context->tables());

        static::assertNull($migrator->executeVersion(Version::fromString('1'), Direction::DOWN)->error);
        static::assertSame(['flow_migrations'], $this->context->tables());
        static::assertSame(
            [['state' => 'started'], ['state' => 'executed'], ['state' => 'started'], ['state' => 'reverted']],
            $this->context->client->fetchAll('SELECT state FROM flow_migrations ORDER BY position'),
        );
    }

    public function test_a_column_and_an_index_keep_the_rows_and_go_back(): void
    {
        $id = clickhouse_column('id', 'UInt64');
        $configuration = $this->configuration(clickhouse_database(self::DATABASE, [
            clickhouse_table('orders', [$id], clickhouse_table_options(orderBy: ['id'])),
        ]));
        $this->generate($configuration, '1');
        new MigrationsFactory($configuration)->createMigrator()->migrate();
        $this->context->client->execute('INSERT INTO orders SELECT number FROM numbers(3)');

        $configuration = $this->configuration(clickhouse_database(self::DATABASE, [
            clickhouse_table(
                'orders',
                [$id, clickhouse_column('note', 'String')],
                clickhouse_table_options(orderBy: ['id'], indexes: ['by_note note TYPE minmax GRANULARITY 1']),
            ),
        ]));
        $this->generate($configuration, '2');
        $migrator = new MigrationsFactory($configuration)->createMigrator();

        static::assertSame([null], array_column($migrator->migrate(), 'error'));
        static::assertSame(
            [['id' => '0', 'note' => ''], ['id' => '1', 'note' => ''], ['id' => '2', 'note' => '']],
            $this->context->client->fetchAll('SELECT id, note FROM orders ORDER BY id'),
        );

        static::assertSame([null], array_column($migrator->migrate(Version::fromString('1')), 'error'));
        static::assertSame(
            [['id' => '0'], ['id' => '1'], ['id' => '2']],
            $this->context->client->fetchAll('SELECT * FROM orders ORDER BY id'),
        );
    }

    public function test_a_created_function_goes_up_down_and_up(): void
    {
        $dropFunction = 'DROP FUNCTION IF EXISTS flow_diff_migration_test_f';
        $this->context->client->execute($dropFunction);
        $configuration = new Configuration(
            $this->context->client,
            clickhouse_manual_catalog_provider(clickhouse_catalog([clickhouse_database(
                self::DATABASE,
            )], [clickhouse_sql_function('flow_diff_migration_test_f', 'x -> x + 1')])),
            $this->directory->path,
            'App\\Migrations',
        );
        $this->generate($configuration, '1');
        $migrator = new MigrationsFactory($configuration)->createMigrator();

        try {
            foreach ([Direction::UP, Direction::DOWN, Direction::UP] as $direction) {
                static::assertNull($migrator->executeVersion(Version::fromString('1'), $direction)->error);
            }

            static::assertSame(
                2,
                $this->context->client->fetchScalarInt('SELECT toInt32(flow_diff_migration_test_f(1))'),
            );
        } finally {
            $this->context->client->execute($dropFunction);
        }
    }

    public function test_a_wider_type_has_no_way_back(): void
    {
        foreach (['1' => 'Int32', '2' => 'Int64'] as $version => $type) {
            $configuration = $this->configuration(clickhouse_database(self::DATABASE, [
                clickhouse_table('orders', [clickhouse_column('total', $type)]),
            ]));
            $this->generate($configuration, (string) $version);

            static::assertSame(
                [null],
                array_column(new MigrationsFactory($configuration)->createMigrator()->migrate(), 'error'),
            );
        }

        static::assertFileExists($this->directory->path . '/1_change/rollback.php');
        static::assertFileExists($this->directory->path . '/2_change/migration.php');
        static::assertFileDoesNotExist($this->directory->path . '/2_change/rollback.php');
        static::assertSame(
            'Migration "2" is irreversible and cannot be rolled back.',
            new MigrationsFactory($configuration)
                ->createMigrator()
                ->executeVersion(Version::fromString('2'), Direction::DOWN)
                ->error?->getMessage(),
        );
    }
}
