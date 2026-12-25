<?php

declare(strict_types=1);

namespace Flow\Bridge\Symfony\ClickHouseBundle;

use Flow\Bridge\Symfony\ClickHouseBundle\Attribute\AsCatalogProvider;
use Flow\Bridge\Symfony\ClickHouseBundle\Command\CreateDatabaseCommand;
use Flow\Bridge\Symfony\ClickHouseBundle\Command\CurrentCommand;
use Flow\Bridge\Symfony\ClickHouseBundle\Command\DiffCommand;
use Flow\Bridge\Symfony\ClickHouseBundle\Command\DropDatabaseCommand;
use Flow\Bridge\Symfony\ClickHouseBundle\Command\ExecuteCommand;
use Flow\Bridge\Symfony\ClickHouseBundle\Command\FormatSqlCommand;
use Flow\Bridge\Symfony\ClickHouseBundle\Command\GenerateCommand;
use Flow\Bridge\Symfony\ClickHouseBundle\Command\LatestCommand;
use Flow\Bridge\Symfony\ClickHouseBundle\Command\ListCommand;
use Flow\Bridge\Symfony\ClickHouseBundle\Command\MigrateCommand;
use Flow\Bridge\Symfony\ClickHouseBundle\Command\ResolveCommand;
use Flow\Bridge\Symfony\ClickHouseBundle\Command\RunSqlCommand;
use Flow\Bridge\Symfony\ClickHouseBundle\Command\StatusCommand;
use Flow\Bridge\Symfony\ClickHouseBundle\Command\UpToDateCommand;
use Flow\Bridge\Symfony\ClickHouseBundle\Connection\ConnectionParametersFactory;
use Flow\Bridge\Symfony\ClickHouseBundle\DependencyInjection\Compiler\CatalogProviderPass;
use Flow\Bridge\Symfony\ClickHouseBundle\Lock\SymfonyMigrationLock;
use Flow\Bridge\Symfony\ClickHouseBundle\Profiler\ExplainQueryController;
use Flow\Bridge\Symfony\ClickHouseBundle\Profiler\FlowClickHouseDataCollector;
use Flow\Bridge\Symfony\ClickHouseBundle\Profiler\FlowClickHouseMigrationsDataCollector;
use Flow\Bridge\Symfony\ClickHouseBundle\Profiler\QueryRecorder;
use Flow\Bridge\Symfony\ClickHouseBundle\Profiler\RecordingTransport;
use Flow\ClickHouse\Client\ClickHouseExtensionTransport;
use Flow\ClickHouse\Client\Client;
use Flow\ClickHouse\Client\ConnectionParameters;
use Flow\ClickHouse\Client\CurlOptions;
use Flow\ClickHouse\Client\CurlTransport;
use Flow\ClickHouse\Client\Telemetry\ClickHouseTelemetryConfig;
use Flow\ClickHouse\Client\Telemetry\ClickHouseTelemetryOptions;
use Flow\ClickHouse\Migrations\Configuration;
use Flow\ClickHouse\Migrations\Generator\DiffMigrationGenerator;
use Flow\ClickHouse\Migrations\Generator\FilesystemMigrationGenerator;
use Flow\ClickHouse\Migrations\Generator\MigrationGenerator;
use Flow\ClickHouse\Migrations\Lock\NoMigrationLock;
use Flow\ClickHouse\Migrations\Lock\TableMigrationLock;
use Flow\ClickHouse\Migrations\MigrationMode;
use Flow\ClickHouse\Migrations\MigrationsFactory;
use Flow\ClickHouse\Migrations\Migrator;
use Flow\ClickHouse\Migrations\Repository\FilesystemMigrationRepository;
use Flow\ClickHouse\Migrations\Repository\MigrationRepository;
use Flow\ClickHouse\Migrations\Store\MigrationStore;
use Flow\ClickHouse\Migrations\VersionGenerator\TimestampVersionGenerator;
use Flow\ClickHouse\Migrations\VersionResolver;
use Flow\ClickHouse\Schema\Catalog;
use Flow\ClickHouse\Schema\Exclusion\AnyExclusionPolicy;
use Flow\ClickHouse\Schema\Exclusion\ExclusionPolicy;
use Flow\ClickHouse\Schema\Exclusion\NameExclusionPolicy;
use Flow\ClickHouse\Schema\Exclusion\SchemaObjectType;
use Flow\ClickHouse\Schema\Exclusion\ScopedExclusionPolicy;
use Flow\ClickHouse\Schema\ManualCatalogProvider;
use Flow\ClickHouse\Schema\TypesMap;
use Flow\Filesystem\Local\NativeLocalFilesystem;
use Flow\Filesystem\Path;
use Flow\Telemetry\Provider\Clock\SystemClock;
use InvalidArgumentException;
use Override;
use Symfony\Component\Config\Definition\Configurator\DefinitionConfigurator;
use Symfony\Component\Config\Definition\Exception\InvalidConfigurationException;
use Symfony\Component\DependencyInjection\ChildDefinition;
use Symfony\Component\DependencyInjection\ContainerBuilder;
use Symfony\Component\DependencyInjection\Definition;
use Symfony\Component\DependencyInjection\Exception\LogicException;
use Symfony\Component\DependencyInjection\Loader\Configurator\ContainerConfigurator;
use Symfony\Component\DependencyInjection\Reference;
use Symfony\Component\DependencyInjection\ServiceLocator;
use Symfony\Component\HttpKernel\Bundle\AbstractBundle;
use Symfony\Component\Lock\LockFactory;

use function array_column;
use function array_combine;
use function array_filter;
use function array_key_exists;
use function array_key_first;
use function array_keys;
use function array_map;
use function class_exists;
use function count;
use function extension_loaded;
use function Flow\Types\DSL\type_string;
use function implode;
use function in_array;
use function is_array;
use function is_bool;
use function is_int;
use function is_string;
use function parse_url;
use function sprintf;
use function str_starts_with;
use function strtolower;
use function substr;

use const PHP_URL_SCHEME;

/**
 * @type CurlConfig = array{connect_timeout_ms?: int, timeout_ms?: int, compression?: bool, proxy?: ?string, ca_info_path?: ?string, ssl_cert_path?: ?string, ssl_key_path?: ?string, ssl_verify_peer?: bool, ssl_verify_host?: bool}
 * @type TelemetryConfig = array{service_id: string, clock_service_id: ?string, trace_queries: bool, collect_metrics: bool, log_queries: bool, max_query_length: int, include_parameters: bool, max_parameters: int, max_parameter_length: int}
 * @type CatalogProviderConfig = array{catalog_provider_id: ?string, catalog: mixed}
 * @type ExcludeConfig = array{database: ?string, table: ?string, exact: ?string, starts_with: ?string, ends_with: ?string, pattern: ?string, policy_id: ?string, type: ?string, for_database: ?string}
 * @type LockConfig = array{type: 'none'|'service'|'symfony'|'table', timeout: int, ttl: int, factory_service_id: string, service_id: ?string}
 * @type MigrationsConfig = array{enabled: bool, connection: ?string, directory: string, namespace: string, table_name: string, table_database: ?string, migration_file_name: string, rollback_file_name: string, generate_rollback: bool, drop_if_exists: bool, mode: string, lock: LockConfig, context: array<string, mixed>, exclude: list<ExcludeConfig>}
 * @type ConnectionConfig = array{dsn: string, database: ?string, host: ?string, port: ?int, user: ?string, password: ?string, database_suffix: ?string, settings: array<string, null|scalar>, context: array<string, mixed>, profiler: bool, transport: 'curl'|'extension', curl?: CurlConfig, telemetry?: TelemetryConfig}
 * @type ProfilerConfig = array{enabled: ?bool, include_parameters: bool, max_queries: int, max_query_length: int, max_retained_parameters: int, migrations: bool}
 */
final class FlowClickHouseBundle extends AbstractBundle
{
    public const string SERVICE_CONTAINER = 'service_container';

    private const array MIGRATIONS_LOCK_KEYS = [
        'table' => ['timeout'],
        'symfony' => ['timeout', 'ttl', 'factory_service_id'],
        'service' => ['timeout', 'service_id'],
        'none' => [],
    ];

    private const string WEB_PROFILER_BUNDLE = 'Symfony\Bundle\WebProfilerBundle\WebProfilerBundle';

    private const array EXCLUDE_MATCHER_KEYS = [
        'database',
        'table',
        'exact',
        'starts_with',
        'ends_with',
        'pattern',
        'policy_id',
    ];

    #[Override]
    protected string $extensionAlias = 'flow_clickhouse';

    #[Override]
    public function build(ContainerBuilder $container): void
    {
        parent::build($container);

        $container->addCompilerPass(new CatalogProviderPass());
        $container->registerAttributeForAutoconfiguration(AsCatalogProvider::class, static function (
            ChildDefinition $definition,
        ): void {
            $definition->addTag('flow.clickhouse.catalog_provider');
        });
    }

    #[Override]
    public function configure(DefinitionConfigurator $definition): void
    {
        $this->configureConnections($definition);
        $this->configureMigrations($definition);
        $this->configureCatalogProviders($definition);
        $this->configureProfiler($definition);
    }

    private function configureProfiler(DefinitionConfigurator $definition): void
    {
        $definition
            ->rootNode()
            ->children()
            ->arrayNode('profiler')
            ->info('The queries panel of the Symfony web profiler. It needs symfony/web-profiler-bundle.')
            ->addDefaultsIfNotSet()
            ->children()
            ->variableNode('enabled')
            ->info(
                'null: on if the web profiler bundle is registered and the kernel runs in debug mode. true or false forces it.',
            )
            ->defaultNull()
            ->validate()
            ->ifTrue(static fn(mixed $enabled): bool => $enabled !== null && !is_bool($enabled))
            ->thenInvalid('flow_clickhouse.profiler.enabled must be true, false, or null')
            ->end()
            ->end()
            ->booleanNode('include_parameters')
            ->info('Shows the query parameters in the panel, and the message of a failed query.')
            ->defaultTrue()
            ->end()
            ->integerNode('max_queries')
            ->info('The panel keeps this many queries. The oldest one is dropped first.')
            ->defaultValue(1000)
            ->min(1)
            ->end()
            ->integerNode('max_query_length')
            ->info('A longer statement is cut. The panel cannot explain a statement that was cut.')
            ->defaultValue(1000)
            ->min(1)
            ->end()
            ->integerNode('max_retained_parameters')
            ->info('A query with more parameters keeps none of them, because EXPLAIN needs all or none.')
            ->defaultValue(100)
            ->min(0)
            ->end()
            ->booleanNode('migrations')
            ->info('Shows the migrations panel. It reads the migration state on every profiled request.')
            ->defaultTrue()
            ->end()
            ->end()
            ->end();
    }

    private function configureConnections(DefinitionConfigurator $definition): void
    {
        $definition
            ->rootNode()
            ->children()
            ->arrayNode('connections')
            ->isRequired()
            ->requiresAtLeastOneElement()
            ->useAttributeAsKey('name')
            ->arrayPrototype()
            ->validate()
            ->ifTrue(
                static fn(array $connection): bool => (
                    is_int($connection['port'] ?? null)
                    && ($connection['port'] < 1 || $connection['port'] > 65_535)
                ),
            )
            ->thenInvalid('The "port" override must be between 1 and 65535.')
            ->end()
            ->validate()
            ->ifTrue(
                static fn(array $connection): bool => (
                    ($connection['transport'] ?? 'curl') === 'extension'
                    && is_array($connection['curl'] ?? null)
                    && $connection['curl'] !== []
                ),
            )
            ->then(
                static fn(
                    array $connection,
                ): never => throw new InvalidArgumentException(sprintf('The keys "%s" of "curl" do not work with "transport: extension". Remove them, or set "transport: curl".', implode(
                    '", "',
                    array_keys(is_array($connection['curl'] ?? null) ? $connection['curl'] : []),
                ))),
            )
            ->end()
            ->validate()
            ->ifTrue(static fn(array $connection): bool => in_array(
                '',
                [$connection['database'] ?? null, $connection['host'] ?? null, $connection['user'] ?? null],
                true,
            ))
            ->thenInvalid(
                'An override of "database", "host" or "user" cannot be empty. Remove the key to keep the part of the DSN.',
            )
            ->end()
            ->children()
            ->scalarNode('dsn')
            ->isRequired()
            ->cannotBeEmpty()
            ->info(
                'ClickHouse connection DSN, for example http://user:password@localhost:8123/database, or clickhouse://user:password@localhost:9000/database with "transport: extension"',
            )
            ->end()
            ->scalarNode('database')
            ->defaultNull()
            ->info('Overrides the database of the DSN.')
            ->end()
            ->scalarNode('host')
            ->defaultNull()
            ->info('Overrides the host of the DSN.')
            ->end()
            ->integerNode('port')
            ->defaultNull()
            ->info('Overrides the port of the DSN.')
            ->end()
            ->scalarNode('user')
            ->defaultNull()
            ->info('Overrides the user of the DSN.')
            ->end()
            ->scalarNode('password')
            ->defaultNull()
            ->info('Overrides the password of the DSN.')
            ->end()
            ->scalarNode('database_suffix')
            ->defaultValue('')
            ->info('Text at the end of the database name, for example _test.')
            ->end()
            ->arrayNode('curl')
            ->info('Options of the HTTP connection. An option that is not set keeps the default of the library.')
            ->validate()
            ->ifTrue(
                static fn(array $curl): bool => (
                    ($curl['ssl_key_path'] ?? null) !== null
                    && ($curl['ssl_cert_path'] ?? null) === null
                ),
            )
            ->thenInvalid('"ssl_key_path" needs "ssl_cert_path".')
            ->end()
            ->children()
            ->integerNode('connect_timeout_ms')
            ->min(0)
            ->end()
            ->integerNode('timeout_ms')
            ->min(0)
            ->info('Limit for the whole request, 0 for no limit.')
            ->end()
            ->booleanNode('compression')
            ->end()
            ->scalarNode('proxy')
            ->end()
            ->scalarNode('ca_info_path')
            ->end()
            ->scalarNode('ssl_cert_path')
            ->end()
            ->scalarNode('ssl_key_path')
            ->end()
            ->booleanNode('ssl_verify_peer')
            ->end()
            ->booleanNode('ssl_verify_host')
            ->end()
            ->end()
            ->end()
            ->arrayNode('settings')
            ->info(
                'ClickHouse settings that are sent with every query, for example max_execution_time. They win over the DSN. Values are strings or integers.',
            )
            ->useAttributeAsKey('name')
            ->scalarPrototype()
            ->end()
            ->end()
            ->arrayNode('context')
            ->info(
                'Values for row mappers, which read them with Context::get(). They can be literals, @service_id references, %parameter% placeholders or %env(VAR)% expressions.',
            )
            ->useAttributeAsKey('name')
            ->variablePrototype()
            ->end()
            ->end()
            ->booleanNode('profiler')
            ->info('Records the queries of this connection in the web profiler panel when the profiler is on.')
            ->defaultTrue()
            ->end()
            ->enumNode('transport')
            ->info(
                'curl: the HTTP interface. extension: the native protocol, with the PHP extension "clickhouse" and the native port in the DSN.',
            )
            ->values(['curl', 'extension'])
            ->defaultValue('curl')
            ->end()
            ->arrayNode('telemetry')
            ->children()
            ->scalarNode('service_id')
            ->isRequired()
            ->cannotBeEmpty()
            ->info('Service ID of the Telemetry instance, for example flow.telemetry')
            ->end()
            ->scalarNode('clock_service_id')
            ->defaultNull()
            ->info('Service ID of a PSR ClockInterface. Default: a SystemClock')
            ->end()
            ->booleanNode('trace_queries')
            ->defaultTrue()
            ->end()
            ->booleanNode('collect_metrics')
            ->defaultTrue()
            ->end()
            ->booleanNode('log_queries')
            ->defaultFalse()
            ->end()
            ->integerNode('max_query_length')
            ->defaultValue(1000)
            ->min(0)
            ->end()
            ->booleanNode('include_parameters')
            ->defaultFalse()
            ->end()
            ->integerNode('max_parameters')
            ->defaultValue(10)
            ->min(0)
            ->end()
            ->integerNode('max_parameter_length')
            ->defaultValue(100)
            ->min(0)
            ->end()
            ->end()
            ->end()
            ->end()
            ->end();
    }

    private function configureMigrations(DefinitionConfigurator $definition): void
    {
        $definition
            ->rootNode()
            ->children()
            ->arrayNode('migrations')
            ->canBeEnabled()
            ->children()
            ->scalarNode('connection')
            ->defaultNull()
            ->info('The connection that migrations run against. Default: the first connection.')
            ->end()
            ->scalarNode('directory')
            ->defaultValue('%kernel.project_dir%/migrations')
            ->cannotBeEmpty()
            ->end()
            ->scalarNode('namespace')
            ->defaultValue('App\\Migrations')
            ->cannotBeEmpty()
            ->end()
            ->scalarNode('table_name')
            ->defaultValue('flow_migrations')
            ->cannotBeEmpty()
            ->end()
            ->scalarNode('table_database')
            ->defaultNull()
            ->info('The database of the migrations table. Default: the database of the connection.')
            ->end()
            ->scalarNode('migration_file_name')
            ->defaultValue('migration.php')
            ->cannotBeEmpty()
            ->end()
            ->scalarNode('rollback_file_name')
            ->defaultValue('rollback.php')
            ->cannotBeEmpty()
            ->end()
            ->booleanNode('generate_rollback')
            ->defaultTrue()
            ->info('Write a rollback file next to each migration (default: true)')
            ->end()
            ->booleanNode('drop_if_exists')
            ->defaultFalse()
            ->info('Write IF EXISTS into the DROP statements of a diff (default: false)')
            ->end()
            ->enumNode('mode')
            ->info(
                '"all_pending": migrate runs every pending migration in version order. "strict_order": migrate fails before it runs anything if a pending migration is older than the latest executed one.',
            )
            ->values(['all_pending', 'strict_order'])
            ->defaultValue('all_pending')
            ->end()
            ->arrayNode('lock')
            ->info('The lock that stops two processes from running migrations at the same time.')
            ->addDefaultsIfNotSet()
            ->beforeNormalization()
            ->always(static function (mixed $lock): mixed {
                if (!is_array($lock)) {
                    return $lock;
                }

                foreach (self::MIGRATIONS_LOCK_KEYS as $type => $allowed) {
                    if (($lock['type'] ?? 'table') !== $type) {
                        continue;
                    }

                    foreach (array_keys($lock) as $key) {
                        if ($key !== 'type' && !in_array($key, $allowed, true)) {
                            throw new InvalidConfigurationException(sprintf(
                                'The "%s" parameter is not supported when flow_clickhouse.migrations.lock.type is "%s".',
                                $key,
                                $type,
                            ));
                        }
                    }
                }

                return $lock;
            })
            ->end()
            ->children()
            ->enumNode('type')
            ->info(
                '"table" (a table in ClickHouse), "symfony" (LockFactory of symfony/lock), "service" (an own MigrationLock service) or "none"',
            )
            ->values(['table', 'symfony', 'service', 'none'])
            ->defaultValue('table')
            ->end()
            ->integerNode('timeout')
            ->info('Seconds that flow:clickhouse:migrations:migrate waits for a busy lock')
            ->defaultValue(300)
            ->min(0)
            ->end()
            ->integerNode('ttl')
            ->info('Seconds that a "symfony" lock lives. It must outlive the longest migration run.')
            ->defaultValue(3600)
            ->min(1)
            ->end()
            ->scalarNode('factory_service_id')
            ->info('LockFactory service of the "symfony" type')
            ->defaultValue('lock.factory')
            ->cannotBeEmpty()
            ->end()
            ->scalarNode('service_id')
            ->info('MigrationLock service of the "service" type')
            ->defaultNull()
            ->end()
            ->end()
            ->validate()
            ->ifTrue(static fn(array $lock): bool => $lock['type'] === 'service' && ($lock['service_id'] ?? '') === '')
            ->thenInvalid('flow_clickhouse.migrations.lock.type "service" requires a non-empty "service_id".')
            ->end()
            ->end()
            ->arrayNode('context')
            ->info(
                'Attributes of the migration context, next to the service container (FlowClickHouseBundle::SERVICE_CONTAINER). A migration reads them with MigrationContext::attribute(). A value is a literal, a "@service_id" reference ("@@" for a literal "@"), a %parameter% or an %env(VAR)% expression.',
            )
            ->useAttributeAsKey('name')
            ->variablePrototype()
            ->end()
            ->end()
            ->arrayNode('exclude')
            ->info(
                'Schema objects that the diff leaves out. Each entry has exactly one of: database, table, exact, starts_with, ends_with, pattern, policy_id.',
            )
            ->arrayPrototype()
            ->validate()
            ->ifTrue(
                static fn(array $entry): bool => (
                    count(array_filter(
                        self::EXCLUDE_MATCHER_KEYS,
                        static fn(string $key): bool => ($entry[$key] ?? null) !== null,
                    )) !== 1
                ),
            )
            ->thenInvalid(
                'An exclude entry must have exactly one of: database, table, exact, starts_with, ends_with, pattern, policy_id.',
            )
            ->end()
            ->validate()
            ->ifTrue(
                static fn(array $entry): bool => (
                    ($entry['database'] ?? null) !== null
                    && (($entry['type'] ?? null) !== null || ($entry['for_database'] ?? null) !== null)
                ),
            )
            ->thenInvalid(
                '"type" and "for_database" have no effect next to "database", which leaves out the whole database. Remove them, or name the objects with another key.',
            )
            ->end()
            ->children()
            ->scalarNode('database')
            ->defaultNull()
            ->info('A whole database with all its objects')
            ->end()
            ->scalarNode('table')
            ->defaultNull()
            ->info('A table by its exact name')
            ->end()
            ->scalarNode('exact')
            ->defaultNull()
            ->info('Every object with exactly this name')
            ->end()
            ->scalarNode('starts_with')
            ->defaultNull()
            ->info('Every object whose name starts with this prefix')
            ->end()
            ->scalarNode('ends_with')
            ->defaultNull()
            ->info('Every object whose name ends with this suffix')
            ->end()
            ->scalarNode('pattern')
            ->defaultNull()
            ->info('Every object whose name matches this regular expression (with delimiters)')
            ->end()
            ->scalarNode('policy_id')
            ->defaultNull()
            ->info('Service ID of a Flow\\ClickHouse\\Schema\\Exclusion\\ExclusionPolicy')
            ->end()
            ->enumNode('type')
            ->values([null, ...array_column(SchemaObjectType::cases(), 'value')])
            ->defaultNull()
            ->info('Only objects of this type')
            ->end()
            ->scalarNode('for_database')
            ->defaultNull()
            ->info('Only objects of this database')
            ->end()
            ->end()
            ->end()
            ->end()
            ->end();
    }

    private function configureCatalogProviders(DefinitionConfigurator $definition): void
    {
        $definition
            ->rootNode()
            ->children()
            ->arrayNode('catalog_providers')
            ->info(
                'Catalogs that are merged with those of #[AsCatalogProvider]. Each entry has either "catalog_provider_id" or "catalog".',
            )
            ->arrayPrototype()
            ->validate()
            ->ifTrue(
                static fn(array $provider): bool => (
                    ($provider['catalog_provider_id'] === null) === ($provider['catalog'] === null)
                ),
            )
            ->thenInvalid('Set either "catalog_provider_id" or "catalog".')
            ->end()
            ->children()
            ->scalarNode('catalog_provider_id')
            ->defaultNull()
            ->info('Service ID of a Flow\\ClickHouse\\Schema\\CatalogProvider')
            ->end()
            ->variableNode('catalog')
            ->defaultNull()
            ->info('A catalog in the form that Catalog::fromArray() reads')
            ->validate()
            ->ifTrue(
                static fn(mixed $catalog): bool => (
                    $catalog !== null
                    && (!is_array($catalog) || !is_array($catalog['databases'] ?? null))
                ),
            )
            ->thenInvalid('A catalog needs the key "databases" with a list of databases.')
            ->end()
            ->end()
            ->end()
            ->end();
    }

    /**
     * @param array<array-key, mixed> $config
     */
    #[Override]
    public function loadExtension(array $config, ContainerConfigurator $configurator, ContainerBuilder $container): void
    {
        /** @var array{connections: non-empty-array<string, ConnectionConfig>, catalog_providers: list<CatalogProviderConfig>, migrations: MigrationsConfig, profiler: ProfilerConfig} $config */
        foreach ($config['connections'] as $name => $connection) {
            $this->registerConnection($name, $connection, $container);
        }

        $this->registerProfiler(
            $config['profiler'],
            array_keys(array_filter(
                $config['connections'],
                static fn(array $connection): bool => $connection['profiler'],
            )),
            $container,
        );

        $default = array_key_first($config['connections']);

        $container->setAlias(Client::class, "flow.clickhouse.{$default}.client");
        $container->setAlias(ConnectionParameters::class, "flow.clickhouse.{$default}.connection_parameters");
        $container->setParameter('flow.clickhouse.connections', array_keys($config['connections']));

        $this->registerCatalogProviders($config['catalog_providers'], $container);
        $this->registerCommandServices(array_keys($config['connections']), $container);

        if (!$config['migrations']['enabled']) {
            return;
        }

        $connection = $config['migrations']['connection'] ?? $default;

        if (!array_key_exists($connection, $config['connections'])) {
            throw new LogicException(sprintf(
                'Migrations are configured to run against connection "%s", but it is not defined. Available connections: %s.',
                $connection,
                implode(', ', array_keys($config['connections'])),
            ));
        }

        $this->registerMigrations($connection, $config['migrations'], $container);

        if (
            !$config['profiler']['migrations'] || !$container->hasDefinition('flow.clickhouse.profiler.query_recorder')
        ) {
            return;
        }

        $container->setDefinition(
            'flow.clickhouse.profiler.migrations_configuration',
            new ChildDefinition('flow.clickhouse.migrations.configuration')
                ->replaceArgument(0, new Definition(Client::class, [
                    new Reference(
                        $container->hasDefinition("flow.clickhouse.{$connection}.transport.profiler")
                            ? "flow.clickhouse.{$connection}.transport.profiler.inner"
                            : "flow.clickhouse.{$connection}.transport",
                    ),
                ]))
                ->setPublic(false),
        );

        $container
            ->register('flow.clickhouse.profiler.migrations_collector', FlowClickHouseMigrationsDataCollector::class)
            ->setArguments([
                $connection,
                new Definition(Migrator::class)->setFactory([
                    new Definition(MigrationsFactory::class, [
                        new Reference('flow.clickhouse.profiler.migrations_configuration'),
                        new Reference('flow.clickhouse.migrations.repository'),
                    ]),
                    'createMigrator',
                ]),
                new Reference('flow.clickhouse.profiler.migrations_configuration'),
            ])
            ->addTag('data_collector', [
                'id' => 'flow_clickhouse_migrations',
                'template' => '@FlowClickHouse/Collector/migrations.html.twig',
                'priority' => 239,
            ]);
    }

    /**
     * @param ProfilerConfig $profiler
     * @param list<string> $connections the connections that are recorded
     */
    private function registerProfiler(array $profiler, array $connections, ContainerBuilder $container): void
    {
        if ($profiler['enabled'] === false) {
            return;
        }

        $bundles = $container->hasParameter('kernel.bundles') ? $container->getParameter('kernel.bundles') : [];
        $hasWebProfiler = is_array($bundles) && in_array(self::WEB_PROFILER_BUNDLE, $bundles, true);

        if ($profiler['enabled'] === true && !$hasWebProfiler) {
            throw new LogicException(
                'flow_clickhouse.profiler.enabled is true but symfony/web-profiler-bundle is not registered in the kernel. Install it (composer require --dev symfony/web-profiler-bundle) and enable it for this environment, or set profiler.enabled to null or false.',
            );
        }

        if (
            $profiler['enabled'] === null
            && (
                !$hasWebProfiler
                || !$container->hasParameter('kernel.debug')
                || $container->getParameter('kernel.debug') !== true
            )
        ) {
            return;
        }

        $container
            ->register('flow.clickhouse.profiler.query_recorder', QueryRecorder::class)
            ->setArguments([
                $profiler['include_parameters'],
                $profiler['max_queries'],
                $profiler['max_query_length'],
                $profiler['max_retained_parameters'],
            ])
            ->setPublic(true);

        $container
            ->register('flow.clickhouse.profiler.collector', FlowClickHouseDataCollector::class)
            ->setArguments([new Reference('flow.clickhouse.profiler.query_recorder')])
            ->addTag('data_collector', [
                'id' => 'flow_clickhouse',
                'template' => '@FlowClickHouse/Collector/clickhouse.html.twig',
                'priority' => 240,
            ]);

        foreach ($connections as $name) {
            $container
                ->register("flow.clickhouse.{$name}.transport.profiler", RecordingTransport::class)
                ->setDecoratedService("flow.clickhouse.{$name}.transport")
                ->setArguments([
                    new Reference("flow.clickhouse.{$name}.transport.profiler.inner"),
                    new Reference('flow.clickhouse.profiler.query_recorder'),
                    $name,
                ]);
        }

        $container
            ->register('flow.clickhouse.profiler.client_locator', ServiceLocator::class)
            ->setArguments([array_map(
                static fn(string $name): Reference => new Reference("flow.clickhouse.{$name}.client"),
                array_combine($connections, $connections),
            )])
            ->addTag('container.service_locator');

        $container
            ->register(ExplainQueryController::class, ExplainQueryController::class)
            ->setArguments([
                new Reference('twig'),
                new Reference('flow.clickhouse.profiler.client_locator'),
                new Reference('profiler'),
            ])
            ->setPublic(true);
    }

    /** Twig finds Resources/views only below this directory */
    #[Override]
    public function getPath(): string
    {
        return __DIR__;
    }

    /**
     * @param list<ExcludeConfig> $exclude
     */
    private function exclusionPolicy(array $exclude): ?Definition
    {
        return (
            $exclude === []
                ? null
                : new Definition(AnyExclusionPolicy::class, array_map($this->exclusionPolicyEntry(...), $exclude))
        );
    }

    /**
     * @param ExcludeConfig $entry
     */
    private function exclusionPolicyEntry(array $entry): Definition|Reference
    {
        if ($entry['database'] !== null) {
            return new Definition(ExclusionPolicy::class, [$entry['database']])->setFactory(
                'Flow\ClickHouse\DSL\clickhouse_exclude_database',
            );
        }

        $matcher = new Reference((string) $entry['policy_id']);

        foreach ([
            'pattern' => 'pattern',
            'ends_with' => 'endsWith',
            'starts_with' => 'startsWith',
            'exact' => 'exact',
            'table' => 'exact',
        ] as $key => $constructor) {
            if ($entry[$key] !== null) {
                $matcher = new Definition(NameExclusionPolicy::class, [$entry[$key]])->setFactory([
                    NameExclusionPolicy::class,
                    $constructor,
                ]);
            }
        }

        $type = $entry['type'] ?? ($entry['table'] === null ? null : SchemaObjectType::TABLE->value);

        return (
            $type === null && $entry['for_database'] === null
                ? $matcher
                : new Definition(ScopedExclusionPolicy::class, [
                    $matcher,
                    $type === null ? null : SchemaObjectType::from($type),
                    $entry['for_database'],
                ])
        );
    }

    /**
     * @param array<string, mixed> $context
     *
     * @return array<string, mixed>
     */
    private function contextValues(array $context): array
    {
        return array_map(static fn(mixed $value): mixed => match (true) {
            is_string($value) && str_starts_with($value, '@@') => substr($value, 1),
            is_string($value) && str_starts_with($value, '@') => new Reference(substr($value, 1)),
            default => $value,
        }, $context);
    }

    /**
     * @param MigrationsConfig $migrations
     */
    private function registerMigrations(string $connection, array $migrations, ContainerBuilder $container): void
    {
        $configuration = new Reference('flow.clickhouse.migrations.configuration');
        $factory = new Reference('flow.clickhouse.migrations.factory');

        $container->setParameter('flow.clickhouse.migrations.connection', $connection);
        $container->setParameter('flow.clickhouse.migrations.lock_timeout', $migrations['lock']['timeout']);

        $container
            ->register('flow.clickhouse.migrations.configuration', Configuration::class)
            ->setArguments([
                new Reference("flow.clickhouse.{$connection}.client"),
                new Reference('flow.clickhouse.catalog_provider'),
                $migrations['directory'],
                $migrations['namespace'],
                $migrations['table_name'],
                $migrations['table_database'],
                $migrations['migration_file_name'],
                $migrations['rollback_file_name'],
                $migrations['generate_rollback'],
                $this->exclusionPolicy($migrations['exclude']),
                $migrations['drop_if_exists'],
                [
                    ...$this->contextValues($migrations['context']),
                    self::SERVICE_CONTAINER => new Reference('service_container'),
                ],
                MigrationMode::from($migrations['mode']),
                $this->registerMigrationsLock($connection, $migrations['lock'], $container),
            ])
            ->setPublic(true);

        $container
            ->register('flow.clickhouse.migrations.repository', FilesystemMigrationRepository::class)
            ->setArguments([
                new Definition(NativeLocalFilesystem::class),
                new Definition(Path::class, [$migrations['directory']])->setFactory([Path::class, 'from']),
                $configuration,
            ])
            ->setPublic(true);

        $container
            ->register('flow.clickhouse.migrations.factory', MigrationsFactory::class)
            ->setArguments([$configuration, new Reference('flow.clickhouse.migrations.repository')]);

        foreach ([
            'current' => [CurrentCommand::class, ['store', 'migrator']],
            'diff' => [DiffCommand::class, ['diff_generator', 'configuration']],
            'execute' => [ExecuteCommand::class, ['migrator']],
            'generate' => [GenerateCommand::class, ['generator']],
            'latest' => [LatestCommand::class, ['migrator']],
            'list' => [ListCommand::class, ['migrator']],
            'migrate' => [MigrateCommand::class, ['migrator', 'version_resolver', 'configuration']],
            'resolve' => [ResolveCommand::class, ['migrator']],
            'status' => [StatusCommand::class, ['migrator']],
            'up_to_date' => [UpToDateCommand::class, ['migrator']],
        ] as $id => [$class, $services]) {
            $container
                ->register("flow.clickhouse.command.{$id}", $class)
                ->setArguments(array_map(
                    static fn(string $service): Reference => new Reference("flow.clickhouse.migrations.{$service}"),
                    $services,
                ))
                ->addTag('console.command');
        }

        $container
            ->getDefinition('flow.clickhouse.command.migrate')
            ->addArgument('%flow.clickhouse.migrations.lock_timeout%');

        $container
            ->register('flow.clickhouse.migrations.generator', FilesystemMigrationGenerator::class)
            ->setArguments([
                $configuration,
                new Definition(TimestampVersionGenerator::class),
                new Definition(NativeLocalFilesystem::class),
            ])
            ->setPublic(true);

        $container
            ->register('flow.clickhouse.migrations.diff_generator', DiffMigrationGenerator::class)
            ->setFactory([$factory, 'createDiffGenerator'])
            ->setArguments([new Reference('flow.clickhouse.migrations.generator')])
            ->setPublic(true);

        foreach ([
            'migrator' => [Migrator::class, 'createMigrator'],
            'store' => [MigrationStore::class, 'createStore'],
            'version_resolver' => [VersionResolver::class, 'createVersionResolver'],
        ] as $id => [$class, $method]) {
            $container
                ->register("flow.clickhouse.migrations.{$id}", $class)
                ->setFactory([$factory, $method])
                ->setPublic(true);
        }

        foreach ([
            Configuration::class => 'configuration',
            MigrationsFactory::class => 'factory',
            Migrator::class => 'migrator',
            MigrationStore::class => 'store',
            MigrationRepository::class => 'repository',
            VersionResolver::class => 'version_resolver',
            MigrationGenerator::class => 'generator',
            DiffMigrationGenerator::class => 'diff_generator',
        ] as $alias => $id) {
            $container->setAlias($alias, "flow.clickhouse.migrations.{$id}");
        }
    }

    /**
     * @param LockConfig $lock
     */
    private function registerMigrationsLock(string $connection, array $lock, ContainerBuilder $container): Reference
    {
        if ($lock['type'] === 'service') {
            $container->setAlias('flow.clickhouse.migrations.lock', type_string()->assert($lock['service_id']));

            return new Reference('flow.clickhouse.migrations.lock');
        }

        if ($lock['type'] === 'symfony' && !class_exists(LockFactory::class)) {
            throw new LogicException(
                'flow_clickhouse.migrations.lock.type "symfony" requires the symfony/lock package. Run "composer require symfony/lock".',
            );
        }

        $container->setDefinition('flow.clickhouse.migrations.lock', match ($lock['type']) {
            'table' => new Definition(TableMigrationLock::class, [new Reference(
                "flow.clickhouse.{$connection}.client",
            )]),
            'symfony' => new Definition(SymfonyMigrationLock::class, [
                new Reference($lock['factory_service_id']),
                (float) $lock['ttl'],
            ]),
            'none' => new Definition(NoMigrationLock::class),
        });

        return new Reference('flow.clickhouse.migrations.lock');
    }

    /**
     * @param list<CatalogProviderConfig> $providers
     */
    private function registerCatalogProviders(array $providers, ContainerBuilder $container): void
    {
        $serviceIds = [];

        foreach ($providers as $position => $provider) {
            if ($provider['catalog_provider_id'] !== null) {
                $serviceIds[] = $provider['catalog_provider_id'];

                continue;
            }

            $serviceIds[] = "flow.clickhouse.catalog_provider.{$position}";
            $container
                ->register("flow.clickhouse.catalog_provider.{$position}", ManualCatalogProvider::class)
                ->setArguments([
                    new Definition(Catalog::class, [$provider['catalog']])->setFactory([Catalog::class, 'fromArray']),
                ]);
        }

        $container->setParameter('flow.clickhouse.catalog_provider.service_ids', $serviceIds);
    }

    /**
     * @param non-empty-list<string> $connections
     */
    private function registerCommandServices(array $connections, ContainerBuilder $container): void
    {
        $services = [];

        foreach ($connections as $name) {
            foreach (['client', 'connection_parameters', 'system_client'] as $kind) {
                $services["flow.clickhouse.{$name}.{$kind}"] = new Reference("flow.clickhouse.{$name}.{$kind}");
            }
        }

        $container
            ->register('flow.clickhouse.command_locator', ServiceLocator::class)
            ->setArguments([$services])
            ->addTag('container.service_locator');

        foreach ([
            'database_create' => CreateDatabaseCommand::class,
            'database_drop' => DropDatabaseCommand::class,
            'sql_format' => FormatSqlCommand::class,
            'sql_run' => RunSqlCommand::class,
        ] as $id => $class) {
            $container
                ->register("flow.clickhouse.command.{$id}", $class)
                ->setArguments([new Reference('flow.clickhouse.command_locator'), $connections])
                ->addTag('console.command');
        }
    }

    /**
     * @param ConnectionConfig $connection
     */
    private function registerConnection(string $name, array $connection, ContainerBuilder $container): void
    {
        $container
            ->register("flow.clickhouse.{$name}.connection_parameters", ConnectionParameters::class)
            ->setFactory([ConnectionParametersFactory::class, 'create'])
            ->setArguments([
                $name,
                $connection['dsn'],
                [
                    'database' => $connection['database'],
                    'host' => $connection['host'],
                    'port' => $connection['port'],
                    'user' => $connection['user'],
                    'password' => $connection['password'],
                    'database_suffix' => $connection['database_suffix'],
                    'settings' => $connection['settings'],
                ],
            ])
            ->setPublic(true);

        if ($connection['transport'] === 'curl') {
            $container->setDefinition(
                "flow.clickhouse.{$name}.curl_options",
                $this->curlOptions($connection['curl'] ?? []),
            );
        }

        // an env placeholder has no scheme at build time, the transport refuses such a DSN at its first use
        $scheme = strtolower((string) parse_url($connection['dsn'], PHP_URL_SCHEME));

        if ($connection['transport'] === 'extension' && in_array($scheme, ['http', 'https'], true)) {
            throw new LogicException(sprintf(
                'The connection "%s" has "transport: extension", but its DSN starts with %s://. Write the DSN with clickhouse:// or clickhouses:// and the native port, or set "transport: curl".',
                $name,
                $scheme,
            ));
        }

        if ($connection['transport'] === 'curl' && in_array($scheme, ['clickhouse', 'clickhouses'], true)) {
            throw new LogicException(sprintf(
                'The connection "%s" has "transport: curl", but its DSN starts with %s://. Write the DSN with http:// or https:// and the HTTP port, or set "transport: extension".',
                $name,
                $scheme,
            ));
        }

        if ($connection['transport'] === 'extension' && !extension_loaded('clickhouse')) {
            throw new LogicException(sprintf(
                'The connection "%s" has "transport: extension", but the PHP extension "clickhouse" is not loaded. Install it with: pie install iliaal/php_clickhouse, or set "transport: curl".',
                $name,
            ));
        }

        $transportArguments = $connection['transport'] === 'extension'
            ? []
            : [new Reference("flow.clickhouse.{$name}.curl_options")];
        $transportClass = $connection['transport'] === 'extension'
            ? ClickHouseExtensionTransport::class
            : CurlTransport::class;

        $container
            ->register("flow.clickhouse.{$name}.transport", $transportClass)
            ->setArguments([new Reference("flow.clickhouse.{$name}.connection_parameters"), ...$transportArguments]);

        $container
            ->register("flow.clickhouse.{$name}.client", Client::class)
            ->setArguments([
                new Reference("flow.clickhouse.{$name}.transport"),
                new Definition(TypesMap::class),
                $this->contextValues($connection['context']),
            ])
            ->setPublic(true);

        $container
            ->register("flow.clickhouse.{$name}.system_client", Client::class)
            ->setArguments([
                new Definition($transportClass, [
                    new Definition(ConnectionParameters::class, ['system'])->setFactory([
                        new Reference("flow.clickhouse.{$name}.connection_parameters"),
                        'withDatabase',
                    ]),
                    ...$transportArguments,
                ]),
            ]);

        if (array_key_exists('telemetry', $connection)) {
            $this->registerTelemetry($name, $connection['telemetry'], $container);
        }
    }

    /**
     * @param CurlConfig $curl
     */
    private function curlOptions(array $curl): Definition
    {
        $options = new Definition(CurlOptions::class);

        foreach ([
            'connect_timeout_ms' => 'withConnectTimeout',
            'timeout_ms' => 'withTimeout',
            'compression' => 'withCompression',
            'proxy' => 'withProxy',
            'ca_info_path' => 'withCaInfo',
        ] as $key => $method) {
            if (($curl[$key] ?? null) !== null) {
                $options->addMethodCall($method, [$curl[$key]]);
            }
        }

        if (($curl['ssl_cert_path'] ?? null) !== null) {
            $options->addMethodCall('withSslCertificate', [$curl['ssl_cert_path'], $curl['ssl_key_path'] ?? null]);
        }

        if (array_key_exists('ssl_verify_peer', $curl) || array_key_exists('ssl_verify_host', $curl)) {
            $options->addMethodCall('withSslVerification', [
                $curl['ssl_verify_peer'] ?? true,
                $curl['ssl_verify_host'] ?? true,
            ]);
        }

        return $options;
    }

    /**
     * @param TelemetryConfig $telemetry
     */
    private function registerTelemetry(string $name, array $telemetry, ContainerBuilder $container): void
    {
        $clock = $telemetry['clock_service_id'];

        if ($clock === null) {
            $clock = "flow.clickhouse.{$name}.telemetry.clock";
            $container->register($clock, SystemClock::class);
        }

        $container
            ->register("flow.clickhouse.{$name}.telemetry.config", ClickHouseTelemetryConfig::class)
            ->setArguments([
                new Reference($telemetry['service_id']),
                new Reference($clock),
                new Definition(ClickHouseTelemetryOptions::class, [
                    $telemetry['trace_queries'],
                    $telemetry['collect_metrics'],
                    $telemetry['log_queries'],
                    $telemetry['max_query_length'],
                    $telemetry['include_parameters'],
                    $telemetry['max_parameters'],
                    $telemetry['max_parameter_length'],
                ]),
            ]);

        $container
            ->register("flow.clickhouse.{$name}.client.telemetry", Client::class)
            ->setDecoratedService("flow.clickhouse.{$name}.client")
            ->setFactory([new Reference("flow.clickhouse.{$name}.client.telemetry.inner"), 'withTelemetry'])
            ->setArguments([new Reference("flow.clickhouse.{$name}.telemetry.config")])
            ->setPublic(true);
    }
}
