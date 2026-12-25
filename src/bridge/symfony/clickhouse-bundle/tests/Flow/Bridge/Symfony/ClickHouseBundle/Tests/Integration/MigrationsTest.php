<?php

declare(strict_types=1);

namespace Flow\Bridge\Symfony\ClickHouseBundle\Tests\Integration;

use Flow\Bridge\Symfony\ClickHouseBundle\FlowClickHouseBundle;
use Flow\Bridge\Symfony\ClickHouseBundle\Lock\SymfonyMigrationLock;
use Flow\Bridge\Symfony\ClickHouseBundle\Tests\Context\SymfonyContext;
use Flow\ClickHouse\Client\Client;
use Flow\ClickHouse\Migrations\Configuration;
use Flow\ClickHouse\Migrations\Generator\DiffMigrationGenerator;
use Flow\ClickHouse\Migrations\Generator\FilesystemMigrationGenerator;
use Flow\ClickHouse\Migrations\Generator\MigrationGenerator;
use Flow\ClickHouse\Migrations\Lock\MigrationLock;
use Flow\ClickHouse\Migrations\Lock\NoMigrationLock;
use Flow\ClickHouse\Migrations\Lock\TableMigrationLock;
use Flow\ClickHouse\Migrations\MigrationMode;
use Flow\ClickHouse\Migrations\MigrationsFactory;
use Flow\ClickHouse\Migrations\Migrator;
use Flow\ClickHouse\Migrations\Repository\FilesystemMigrationRepository;
use Flow\ClickHouse\Migrations\Repository\MigrationRepository;
use Flow\ClickHouse\Migrations\Store\ClickHouseMigrationStore;
use Flow\ClickHouse\Migrations\Store\MigrationStore;
use Flow\ClickHouse\Migrations\VersionResolver;
use Flow\ClickHouse\Schema\CatalogProvider;
use Flow\ClickHouse\Schema\Exclusion\ExclusionPolicy;
use Flow\ClickHouse\Schema\Exclusion\SchemaObjectType;
use Flow\Telemetry\Provider\Clock\SystemClock;
use PHPUnit\Framework\Attributes\TestWith;
use PHPUnit\Framework\TestCase;
use Symfony\Component\DependencyInjection\ContainerBuilder;
use Symfony\Component\DependencyInjection\Definition;
use Symfony\Component\Lock\LockFactory;
use Symfony\Component\Lock\Store\InMemoryStore;

use function Flow\ClickHouse\DSL\clickhouse_exclude_any;
use function Flow\ClickHouse\DSL\clickhouse_exclude_database;
use function Flow\ClickHouse\DSL\clickhouse_exclude_ends_with;
use function Flow\ClickHouse\DSL\clickhouse_exclude_exact;
use function Flow\ClickHouse\DSL\clickhouse_exclude_pattern;
use function Flow\ClickHouse\DSL\clickhouse_exclude_scoped;
use function Flow\ClickHouse\DSL\clickhouse_exclude_starts_with;

final class MigrationsTest extends TestCase
{
    protected SymfonyContext $context;

    protected function setUp(): void
    {
        $this->context = new SymfonyContext();
    }

    protected function tearDown(): void
    {
        $this->context->shutdown();
    }

    public function test_connection_chooses_the_client(): void
    {
        $this->context->bootWithMigrations();

        static::assertSame(
            $this->context->service('flow.clickhouse.shop.client', Client::class),
            $this->context->service(Configuration::class, Configuration::class)->client,
        );

        $this->context->bootWithMigrations(['connection' => 'reports']);

        static::assertSame(
            $this->context->service('flow.clickhouse.reports.client', Client::class),
            $this->context->service(Configuration::class, Configuration::class)->client,
        );
    }

    public function test_context_values_and_the_container_are_attributes(): void
    {
        $this->context->bootWithMigrations([
            'context' => [
                'tenant' => 'acme',
                'clock' => '@test.clock',
                'handle' => '@@flow',
                'region' => '%app.region%',
                'limits' => ['rows' => 10],
            ],
        ], static function (ContainerBuilder $container): void {
            $container->setParameter('app.region', 'eu');
            $container->register('test.clock', SystemClock::class)->setPublic(true);
        });

        static::assertSame(
            [
                'tenant' => 'acme',
                'clock' => $this->context->service('test.clock', SystemClock::class),
                'handle' => '@flow',
                'region' => 'eu',
                'limits' => ['rows' => 10],
                FlowClickHouseBundle::SERVICE_CONTAINER => $this->context->container(),
            ],
            $this->context->service(Configuration::class, Configuration::class)->attributes,
        );
    }

    public function test_each_exclude_form_gives_its_policy(): void
    {
        $this->context->bootWithMigrations([
            'exclude' => [
                ['database' => 'tenant_data'],
                ['table' => 'cache'],
                ['table' => 'cache', 'for_database' => 'shop'],
                ['exact' => 'audit'],
                ['exact' => 'audit', 'type' => 'view'],
                ['starts_with' => 'tmp_', 'for_database' => 'shop'],
                ['ends_with' => '_old', 'type' => 'materialized_view', 'for_database' => 'shop'],
                ['pattern' => '/^cache_\d+$/'],
                ['policy_id' => 'test.policy', 'type' => 'function'],
            ],
        ], static function (ContainerBuilder $container): void {
            $container
                ->register('test.policy', ExclusionPolicy::class)
                ->setFactory('Flow\ClickHouse\DSL\clickhouse_exclude_exact')
                ->setArguments(['legacy']);
        });

        static::assertEquals(
            clickhouse_exclude_any(
                clickhouse_exclude_database('tenant_data'),
                clickhouse_exclude_scoped(clickhouse_exclude_exact('cache'), SchemaObjectType::TABLE),
                clickhouse_exclude_scoped(clickhouse_exclude_exact('cache'), SchemaObjectType::TABLE, 'shop'),
                clickhouse_exclude_exact('audit'),
                clickhouse_exclude_scoped(clickhouse_exclude_exact('audit'), SchemaObjectType::VIEW),
                clickhouse_exclude_scoped(clickhouse_exclude_starts_with('tmp_'), database: 'shop'),
                clickhouse_exclude_scoped(
                    clickhouse_exclude_ends_with('_old'),
                    SchemaObjectType::MATERIALIZED_VIEW,
                    'shop',
                ),
                clickhouse_exclude_pattern('/^cache_\d+$/'),
                clickhouse_exclude_scoped(clickhouse_exclude_exact('legacy'), SchemaObjectType::FUNCTION),
            ),
            $this->context->service(Configuration::class, Configuration::class)->exclusionPolicy,
        );
    }

    public function test_exclude_entry_without_a_matcher_is_refused(): void
    {
        $this->expectExceptionMessageIsOrContains(
            'An exclude entry must have exactly one of: database, table, exact, starts_with, ends_with, pattern, policy_id.',
        );

        $this->context->bootWithMigrations(['exclude' => [['type' => 'table']]]);
    }

    /**
     * @param class-string<MigrationLock> $class
     */
    #[TestWith([[], TableMigrationLock::class, 300])]
    #[TestWith([['type' => 'table', 'timeout' => 5], TableMigrationLock::class, 5])]
    #[TestWith([['type' => 'none'], NoMigrationLock::class, 300])]
    public function test_lock_of_the_library(array $lock, string $class, int $timeout): void
    {
        $this->context->bootWithMigrations(['lock' => $lock]);

        static::assertInstanceOf($class, $this->context->service(Configuration::class, Configuration::class)->lock);
        static::assertSame(
            $timeout,
            $this->context->container()->getParameter('flow.clickhouse.migrations.lock_timeout'),
        );
    }

    public function test_lock_of_an_own_service(): void
    {
        $this->context->bootWithMigrations(['lock' => [
            'type' => 'service',
            'service_id' => 'test.lock',
        ]], static function (ContainerBuilder $container): void {
            $container->register('test.lock', NoMigrationLock::class)->setPublic(true);
        });

        static::assertSame(
            $this->context->service('test.lock', NoMigrationLock::class),
            $this->context->service(Configuration::class, Configuration::class)->lock,
        );
    }

    public function test_lock_of_symfony(): void
    {
        $this->context->bootWithMigrations(['lock' => [
            'type' => 'symfony',
            'ttl' => 60,
            'factory_service_id' => 'test.lock_factory',
        ]], static function (ContainerBuilder $container): void {
            $container
                ->register('test.lock_factory', LockFactory::class)
                ->setArguments([new Definition(InMemoryStore::class)])
                ->setPublic(true);
        });

        static::assertEquals(
            new SymfonyMigrationLock($this->context->service('test.lock_factory', LockFactory::class), 60.0),
            $this->context->service(Configuration::class, Configuration::class)->lock,
        );
    }

    public function test_no_catalog_provider_is_refused(): void
    {
        $this->expectExceptionMessageIs(
            'No catalog providers found. Register at least one catalog provider using #[AsCatalogProvider] attribute, "flow.clickhouse.catalog_provider" tag, or "catalog_providers" configuration.',
        );

        $this->context->boot([
            'connections' => ['default' => ['dsn' => 'http://localhost']],
            'migrations' => ['enabled' => true],
        ]);
    }

    public function test_no_migration_services_without_enabled(): void
    {
        $this->context->boot(['connections' => ['default' => ['dsn' => 'http://localhost']]]);

        foreach ([
            Configuration::class,
            MigrationsFactory::class,
            Migrator::class,
            MigrationStore::class,
            MigrationRepository::class,
            VersionResolver::class,
            MigrationGenerator::class,
            DiffMigrationGenerator::class,
            'flow.clickhouse.migrations.configuration',
            'flow.clickhouse.migrations.lock',
        ] as $id) {
            static::assertFalse($this->context->container()->has($id), $id);
        }

        static::assertFalse($this->context->container()->hasParameter('flow.clickhouse.migrations.connection'));
    }

    /**
     * @param class-string $alias
     * @param class-string $class
     */
    #[TestWith(['configuration', Configuration::class, Configuration::class])]
    #[TestWith(['migrator', Migrator::class, Migrator::class])]
    #[TestWith(['store', MigrationStore::class, ClickHouseMigrationStore::class])]
    #[TestWith(['repository', MigrationRepository::class, FilesystemMigrationRepository::class])]
    #[TestWith(['version_resolver', VersionResolver::class, VersionResolver::class])]
    #[TestWith(['generator', MigrationGenerator::class, FilesystemMigrationGenerator::class])]
    #[TestWith(['diff_generator', DiffMigrationGenerator::class, DiffMigrationGenerator::class])]
    public function test_services_and_aliases(string $service, string $alias, string $class): void
    {
        $this->context->bootWithMigrations();

        static::assertSame(
            $this->context->service("flow.clickhouse.migrations.{$service}", $class),
            $this->context->service($alias, $alias),
        );
    }

    public function test_unknown_connection_is_refused(): void
    {
        $this->expectExceptionMessageIs(
            'Migrations are configured to run against connection "nope", but it is not defined. Available connections: shop, reports.',
        );

        $this->context->bootWithMigrations(['connection' => 'nope']);
    }

    public function test_values_reach_the_configuration(): void
    {
        $this->context->bootWithMigrations([
            'directory' => '/app/migrations',
            'namespace' => 'Shop\\Migrations',
            'table_name' => 'shop_migrations',
            'table_database' => 'meta',
            'migration_file_name' => 'up.php',
            'rollback_file_name' => 'down.php',
            'generate_rollback' => false,
            'drop_if_exists' => true,
            'mode' => 'strict_order',
        ]);

        $configuration = $this->context->service(Configuration::class, Configuration::class);

        static::assertSame([
            $this->context->service('flow.clickhouse.catalog_provider', CatalogProvider::class),
            '/app/migrations',
            'Shop\\Migrations',
            'shop_migrations',
            'meta',
            'up.php',
            'down.php',
            false,
            null,
            true,
            MigrationMode::STRICT_ORDER,
        ], [
            $configuration->targetCatalogProvider,
            $configuration->migrationsDirectory,
            $configuration->migrationsNamespace,
            $configuration->tableName,
            $configuration->tableDatabase,
            $configuration->migrationFileName,
            $configuration->rollbackFileName,
            $configuration->generateRollback,
            $configuration->exclusionPolicy,
            $configuration->dropIfExists,
            $configuration->mode,
        ]);
    }
}
