<?php

declare(strict_types=1);

namespace Flow\Bridge\Symfony\ClickHouseBundle\Tests\Unit\DependencyInjection;

use Flow\Bridge\Symfony\ClickHouseBundle\Tests\Context\ConfigurationContext;
use PHPUnit\Framework\Attributes\TestWith;
use PHPUnit\Framework\TestCase;
use Symfony\Component\Config\Definition\Exception\InvalidConfigurationException;

use function array_intersect_key;
use function array_keys;
use function Flow\Types\DSL\type_array;

final class ConfigurationTest extends TestCase
{
    public function test_catalog_providers_accept_a_service_id_and_a_catalog(): void
    {
        $catalog = ['databases' => [['name' => 'shop']]];

        static::assertSame(
            [
                ['catalog_provider_id' => 'app.catalog', 'catalog' => null],
                ['catalog' => $catalog, 'catalog_provider_id' => null],
            ],
            new ConfigurationContext()->process([
                'connections' => ['default' => ['dsn' => 'http://localhost']],
                'catalog_providers' => [['catalog_provider_id' => 'app.catalog'], ['catalog' => $catalog]],
            ])['catalog_providers'],
        );
    }

    public function test_catalog_providers_are_empty_by_default(): void
    {
        static::assertSame(
            [],
            new ConfigurationContext()->process([
                'connections' => ['default' => ['dsn' => 'http://localhost']],
            ])['catalog_providers'],
        );
    }

    /**
     * @param array<string, mixed> $provider
     */
    #[TestWith([[]])]
    #[TestWith([['catalog_provider_id' => 'app.catalog', 'catalog' => ['databases' => []]]])]
    public function test_catalog_provider_needs_a_service_id_or_a_catalog(array $provider): void
    {
        $this->expectException(InvalidConfigurationException::class);
        $this->expectExceptionMessageIsOrContains(
            'Invalid configuration for path "flow_clickhouse.catalog_providers.0": Set either "catalog_provider_id" or "catalog".',
        );

        new ConfigurationContext()->process([
            'connections' => ['default' => ['dsn' => 'http://localhost']],
            'catalog_providers' => [$provider],
        ]);
    }

    #[TestWith(['shop'])]
    #[TestWith([['tables' => []]])]
    #[TestWith([['databases' => 'shop']])]
    public function test_catalog_needs_databases(mixed $catalog): void
    {
        $this->expectException(InvalidConfigurationException::class);
        $this->expectExceptionMessageIsOrContains(
            'Invalid configuration for path "flow_clickhouse.catalog_providers.0.catalog": A catalog needs the key "databases" with a list of databases.',
        );

        new ConfigurationContext()->process([
            'connections' => ['default' => ['dsn' => 'http://localhost']],
            'catalog_providers' => [['catalog' => $catalog]],
        ]);
    }

    public function test_connection_accepts_every_curl_option(): void
    {
        $curl = [
            'connect_timeout_ms' => 1000,
            'timeout_ms' => 60_000,
            'compression' => true,
            'proxy' => 'http://proxy:3128',
            'ca_info_path' => '/ca.pem',
            'ssl_cert_path' => '/client.pem',
            'ssl_key_path' => '/client.key',
            'ssl_verify_peer' => false,
            'ssl_verify_host' => false,
        ];

        static::assertSame(
            $curl,
            new ConfigurationContext()->connection(['dsn' => 'http://localhost', 'curl' => $curl])['curl'],
        );
    }

    /**
     * @param array<string, mixed> $override
     */
    #[TestWith([['port' => 0], 'The "port" override must be between 1 and 65535.'])]
    #[TestWith([['port' => 99_999_999], 'The "port" override must be between 1 and 65535.'])]
    #[TestWith([['database' => ''], 'An override of "database", "host" or "user" cannot be empty.'])]
    #[TestWith([['host' => ''], 'An override of "database", "host" or "user" cannot be empty.'])]
    #[TestWith([['user' => ''], 'An override of "database", "host" or "user" cannot be empty.'])]
    public function test_connection_refuses_an_override_that_cannot_work(array $override, string $message): void
    {
        $this->expectException(InvalidConfigurationException::class);
        $this->expectExceptionMessageIsOrContains($message);

        new ConfigurationContext()->connection(['dsn' => 'http://localhost', ...$override]);
    }

    /**
     * @param array<string, mixed> $entry
     */
    #[TestWith([['starts_with' => 'tmp_', 'ends_with' => '_old'], 'exactly one of'])]
    #[TestWith([['policy_id' => 'app.policy', 'exact' => 'audit'], 'exactly one of'])]
    #[TestWith([['database' => 'logs', 'table' => 'cache'], 'exactly one of'])]
    #[TestWith([['type' => 'view'], 'exactly one of'])]
    #[TestWith([
        ['database' => 'logs', 'type' => 'view'],
        '"type" and "for_database" have no effect next to "database"',
    ])]
    #[TestWith([
        ['database' => 'logs', 'for_database' => 'shop'],
        '"type" and "for_database" have no effect next to "database"',
    ])]
    public function test_migrations_exclude_entry_refuses_keys_that_are_dropped(array $entry, string $message): void
    {
        $this->expectException(InvalidConfigurationException::class);
        $this->expectExceptionMessageIsOrContains($message);

        new ConfigurationContext()->process([
            'connections' => ['default' => ['dsn' => 'http://localhost']],
            'migrations' => ['exclude' => [['table' => 'cache'], $entry]],
        ]);
    }

    public function test_migrations_exclude_error_names_the_position_of_the_entry(): void
    {
        $this->expectException(InvalidConfigurationException::class);
        $this->expectExceptionMessageIsOrContains('"flow_clickhouse.migrations.exclude.1"');

        new ConfigurationContext()->process([
            'connections' => ['default' => ['dsn' => 'http://localhost']],
            'migrations' => ['exclude' => [['table' => 'cache'], ['starts_with' => 'tmp_', 'ends_with' => '_old']]],
        ]);
    }

    public function test_connection_accepts_overrides_of_the_dsn(): void
    {
        $overrides = [
            'database' => 'shop',
            'host' => 'clickhouse',
            'port' => 8124,
            'user' => 'app',
            'password' => 'secret',
            'database_suffix' => '_test',
        ];

        static::assertSame($overrides, array_intersect_key(new ConfigurationContext()->connection([
            'dsn' => 'http://localhost',
            ...$overrides,
        ]), $overrides));
    }

    public function test_connection_defaults(): void
    {
        static::assertSame(
            [
                'dsn' => 'http://localhost',
                'database' => null,
                'host' => null,
                'port' => null,
                'user' => null,
                'password' => null,
                'database_suffix' => '',
                'settings' => [],
                'context' => [],
                'profiler' => true,
                'transport' => 'curl',
            ],
            new ConfigurationContext()->connection(['dsn' => 'http://localhost']),
        );
    }

    public function test_connection_transport_can_be_the_extension(): void
    {
        static::assertSame(
            'extension',
            new ConfigurationContext()->connection([
                'dsn' => 'clickhouse://localhost',
                'transport' => 'extension',
            ])['transport'],
        );
    }

    public function test_connection_refuses_curl_keys_next_to_the_extension_transport(): void
    {
        $this->expectException(InvalidConfigurationException::class);
        $this->expectExceptionMessageIsOrContains(
            'Invalid configuration for path "flow_clickhouse.connections.reports": The keys "timeout_ms", "proxy" of "curl" do not work with "transport: extension". Remove them, or set "transport: curl".',
        );

        new ConfigurationContext()->connections([
            'reports' => [
                'dsn' => 'clickhouse://localhost',
                'transport' => 'extension',
                'curl' => ['timeout_ms' => 500, 'proxy' => 'http://proxy'],
            ],
        ]);
    }

    public function test_connection_profiler_can_be_off(): void
    {
        static::assertFalse(
            new ConfigurationContext()->connection([
                'dsn' => 'http://localhost',
                'profiler' => false,
            ])['profiler'],
        );
    }

    public function test_profiler_defaults(): void
    {
        static::assertSame(
            [
                'enabled' => null,
                'include_parameters' => true,
                'max_queries' => 1000,
                'max_query_length' => 1000,
                'max_retained_parameters' => 100,
                'migrations' => true,
            ],
            new ConfigurationContext()->process([
                'connections' => ['default' => ['dsn' => 'http://localhost']],
            ])['profiler'],
        );
    }

    /**
     * @param array<string, mixed> $profiler
     */
    #[TestWith([['enabled' => 'yes'], 'flow_clickhouse.profiler.enabled must be true, false, or null'])]
    #[TestWith([['max_queries' => 0], '"flow_clickhouse.profiler.max_queries"'])]
    #[TestWith([['max_query_length' => 0], '"flow_clickhouse.profiler.max_query_length"'])]
    #[TestWith([['max_retained_parameters' => -1], '"flow_clickhouse.profiler.max_retained_parameters"'])]
    public function test_profiler_refuses_a_wrong_value(array $profiler, string $message): void
    {
        $this->expectException(InvalidConfigurationException::class);
        $this->expectExceptionMessageIsOrContains($message);

        new ConfigurationContext()->process([
            'connections' => ['default' => ['dsn' => 'http://localhost']],
            'profiler' => $profiler,
        ]);
    }

    public function test_profiler_accepts_its_lower_limits(): void
    {
        $limits = ['max_queries' => 1, 'max_query_length' => 1, 'max_retained_parameters' => 0];

        static::assertSame($limits, array_intersect_key(
            type_array()->assert(
                new ConfigurationContext()->process([
                    'connections' => ['default' => ['dsn' => 'http://localhost']],
                    'profiler' => $limits,
                ])['profiler'],
            ),
            $limits,
        ));
    }

    public function test_connections_need_at_least_one_element(): void
    {
        $this->expectException(InvalidConfigurationException::class);
        $this->expectExceptionMessageIsOrContains(
            'The path "flow_clickhouse.connections" should have at least 1 element(s) defined.',
        );

        new ConfigurationContext()->connections([]);
    }

    public function test_context_accepts_every_value(): void
    {
        $context = ['currency' => 'EUR', 'limits' => ['rows' => 10], 'strict' => true];

        static::assertSame(
            $context,
            new ConfigurationContext()->connection(['dsn' => 'http://localhost', 'context' => $context])['context'],
        );
    }

    public function test_curl_has_only_the_options_that_are_set(): void
    {
        static::assertSame(
            ['compression' => false],
            new ConfigurationContext()->connection([
                'dsn' => 'http://localhost',
                'curl' => ['compression' => false],
            ])['curl'],
        );
    }

    public function test_dsn_is_required(): void
    {
        $this->expectException(InvalidConfigurationException::class);
        $this->expectExceptionMessageIsOrContains(
            'The child config "dsn" under "flow_clickhouse.connections.default" must be configured',
        );

        new ConfigurationContext()->connection([]);
    }

    public function test_migrations_accept_every_key(): void
    {
        $migrations = [
            'enabled' => true,
            'connection' => 'shop',
            'directory' => '/app/migrations',
            'namespace' => 'Shop\\Migrations',
            'table_name' => 'shop_migrations',
            'table_database' => 'meta',
            'migration_file_name' => 'up.php',
            'rollback_file_name' => 'down.php',
            'generate_rollback' => false,
            'drop_if_exists' => true,
            'mode' => 'strict_order',
            'lock' => [
                'type' => 'symfony',
                'timeout' => 5,
                'ttl' => 60,
                'factory_service_id' => 'app.lock',
            ],
            'context' => ['tenant' => 'acme', 'clock' => '@app.clock', 'limits' => ['rows' => 10]],
            'exclude' => [],
        ];

        static::assertEquals(
            [...$migrations, 'lock' => [...$migrations['lock'], 'service_id' => null]],
            new ConfigurationContext()->migrations($migrations),
        );
    }

    public function test_migrations_lock_that_is_not_a_map_is_refused(): void
    {
        $this->expectException(InvalidConfigurationException::class);

        new ConfigurationContext()->migrations(['lock' => 'none']);
    }

    public function test_migrations_defaults(): void
    {
        static::assertEquals(
            [
                'enabled' => false,
                'connection' => null,
                'directory' => '%kernel.project_dir%/migrations',
                'namespace' => 'App\\Migrations',
                'table_name' => 'flow_migrations',
                'table_database' => null,
                'migration_file_name' => 'migration.php',
                'rollback_file_name' => 'rollback.php',
                'generate_rollback' => true,
                'drop_if_exists' => false,
                'mode' => 'all_pending',
                'lock' => [
                    'type' => 'table',
                    'timeout' => 300,
                    'ttl' => 3600,
                    'factory_service_id' => 'lock.factory',
                    'service_id' => null,
                ],
                'context' => [],
                'exclude' => [],
            ],
            new ConfigurationContext()->process([
                'connections' => ['default' => ['dsn' => 'http://localhost']],
            ])['migrations'],
        );
    }

    public function test_migrations_exclude_entries(): void
    {
        $empty = [
            'database' => null,
            'table' => null,
            'exact' => null,
            'starts_with' => null,
            'ends_with' => null,
            'pattern' => null,
            'policy_id' => null,
            'type' => null,
            'for_database' => null,
        ];

        static::assertEquals([
            [
                'enabled' => true,
                'exclude' => [
                    [...$empty, 'database' => 'tenant_data'],
                    [...$empty, 'table' => 'cache'],
                    [...$empty, 'exact' => 'audit', 'type' => 'view'],
                    [...$empty, 'starts_with' => 'tmp_', 'for_database' => 'shop'],
                    [...$empty, 'ends_with' => '_old', 'type' => 'materialized_view'],
                    [...$empty, 'pattern' => '/^cache_\d+$/', 'type' => 'table'],
                    [...$empty, 'policy_id' => 'app.policy', 'type' => 'function'],
                ],
            ],
        ], [
            array_intersect_key(
                new ConfigurationContext()->migrations([
                    'exclude' => [
                        ['database' => 'tenant_data'],
                        ['table' => 'cache'],
                        ['exact' => 'audit', 'type' => 'view'],
                        ['starts_with' => 'tmp_', 'for_database' => 'shop'],
                        ['ends_with' => '_old', 'type' => 'materialized_view'],
                        ['pattern' => '/^cache_\d+$/', 'type' => 'table'],
                        ['policy_id' => 'app.policy', 'type' => 'function'],
                    ],
                ]),
                ['enabled' => true, 'exclude' => true],
            ),
        ]);
    }

    /**
     * @param array<string, mixed> $lock
     */
    #[TestWith([['type' => 'table', 'timeout' => 0]])]
    #[TestWith([['type' => 'symfony', 'timeout' => 5, 'ttl' => 60, 'factory_service_id' => 'app.lock']])]
    #[TestWith([['type' => 'service', 'timeout' => 5, 'service_id' => 'app.lock']])]
    #[TestWith([['type' => 'none']])]
    public function test_migrations_lock_accepts_the_keys_of_its_type(array $lock): void
    {
        static::assertEquals(
            ['ttl' => 3600, 'factory_service_id' => 'lock.factory', 'service_id' => null, 'timeout' => 300, ...$lock],
            new ConfigurationContext()->migrations(['lock' => $lock])['lock'],
        );
    }

    /**
     * @param array<string, mixed> $lock
     */
    #[TestWith([['ttl' => 60], 'ttl', 'table'])]
    #[TestWith([['type' => 'table', 'factory_service_id' => 'app.lock'], 'factory_service_id', 'table'])]
    #[TestWith([['type' => 'table', 'service_id' => 'app.lock'], 'service_id', 'table'])]
    #[TestWith([['type' => 'symfony', 'service_id' => 'app.lock'], 'service_id', 'symfony'])]
    #[TestWith([['type' => 'service', 'service_id' => 'app.lock', 'ttl' => 60], 'ttl', 'service'])]
    #[TestWith([['type' => 'none', 'timeout' => 5], 'timeout', 'none'])]
    public function test_migrations_lock_refuses_a_key_of_another_type(array $lock, string $key, string $type): void
    {
        $this->expectException(InvalidConfigurationException::class);
        $this->expectExceptionMessageIs(
            'The "'
            . $key
            . '" parameter is not supported when flow_clickhouse.migrations.lock.type is "'
            . $type
            . '".',
        );

        new ConfigurationContext()->process([
            'connections' => ['default' => ['dsn' => 'http://localhost']],
            'migrations' => ['lock' => $lock],
        ]);
    }

    public function test_migrations_lock_service_needs_a_service_id(): void
    {
        $this->expectException(InvalidConfigurationException::class);
        $this->expectExceptionMessageIsOrContains(
            'flow_clickhouse.migrations.lock.type "service" requires a non-empty "service_id".',
        );

        new ConfigurationContext()->process([
            'connections' => ['default' => ['dsn' => 'http://localhost']],
            'migrations' => ['lock' => ['type' => 'service']],
        ]);
    }

    /**
     * @param array<string, mixed> $migrations
     */
    #[TestWith([['all_or_nothing' => true], 'Unrecognized option "all_or_nothing" under "flow_clickhouse.migrations"'])]
    #[TestWith([['table_schema' => 'public'], 'Unrecognized option "table_schema" under "flow_clickhouse.migrations"'])]
    #[TestWith([['mode' => 'newest'], '"flow_clickhouse.migrations.mode"'])]
    #[TestWith([['drop_if_exists' => 'yes'], '"flow_clickhouse.migrations.drop_if_exists"'])]
    #[TestWith([['directory' => ''], '"flow_clickhouse.migrations.directory"'])]
    #[TestWith([['lock' => ['type' => 'advisory']], '"flow_clickhouse.migrations.lock.type"'])]
    #[TestWith([['lock' => ['timeout' => -1]], '"flow_clickhouse.migrations.lock.timeout"'])]
    #[TestWith([['lock' => ['type' => 'symfony', 'ttl' => 0]], '"flow_clickhouse.migrations.lock.ttl"'])]
    #[TestWith([
        ['exclude' => [['table' => 'cache', 'type' => 'sequence']]],
        '"flow_clickhouse.migrations.exclude.0.type"',
    ])]
    #[TestWith([
        ['exclude' => [['schema' => 'public']]],
        'Unrecognized option "schema" under "flow_clickhouse.migrations.exclude.0"',
    ])]
    public function test_migrations_refuse_a_wrong_key_or_value(array $migrations, string $message): void
    {
        $this->expectException(InvalidConfigurationException::class);
        $this->expectExceptionMessageIsOrContains($message);

        new ConfigurationContext()->process([
            'connections' => ['default' => ['dsn' => 'http://localhost']],
            'migrations' => $migrations,
        ]);
    }

    public function test_several_connections(): void
    {
        static::assertSame(
            ['shop', 'reports'],
            array_keys(new ConfigurationContext()->connections([
                'shop' => ['dsn' => 'http://localhost/shop'],
                'reports' => ['dsn' => 'http://localhost/reports'],
            ])),
        );
    }

    public function test_settings_keep_their_types(): void
    {
        $settings = ['max_execution_time' => 30, 'log_comment' => 'shop', 'async_insert' => false];

        static::assertSame(
            $settings,
            new ConfigurationContext()->connection(['dsn' => 'http://localhost', 'settings' => $settings])['settings'],
        );
    }

    public function test_telemetry_accepts_every_option(): void
    {
        $telemetry = [
            'service_id' => 'app.telemetry',
            'clock_service_id' => 'app.clock',
            'trace_queries' => false,
            'collect_metrics' => false,
            'log_queries' => true,
            'max_query_length' => 500,
            'include_parameters' => true,
            'max_parameters' => 5,
            'max_parameter_length' => 50,
        ];

        static::assertSame(
            $telemetry,
            new ConfigurationContext()->connection([
                'dsn' => 'http://localhost',
                'telemetry' => $telemetry,
            ])['telemetry'],
        );
    }

    public function test_telemetry_defaults(): void
    {
        static::assertSame(
            [
                'service_id' => 'app.telemetry',
                'clock_service_id' => null,
                'trace_queries' => true,
                'collect_metrics' => true,
                'log_queries' => false,
                'max_query_length' => 1000,
                'include_parameters' => false,
                'max_parameters' => 10,
                'max_parameter_length' => 100,
            ],
            new ConfigurationContext()->connection([
                'dsn' => 'http://localhost',
                'telemetry' => ['service_id' => 'app.telemetry'],
            ])['telemetry'],
        );
    }

    public function test_telemetry_needs_a_service_id(): void
    {
        $this->expectException(InvalidConfigurationException::class);
        $this->expectExceptionMessageIsOrContains(
            'The child config "service_id" under "flow_clickhouse.connections.default.telemetry" must be configured',
        );

        new ConfigurationContext()->connection(['dsn' => 'http://localhost', 'telemetry' => ['log_queries' => true]]);
    }

    /**
     * @param array<string, mixed> $connection
     */
    #[TestWith([['port' => 'http'], 'connections.default.port'])]
    #[TestWith([['curl' => ['connect_timeout_ms' => '5s']], 'connections.default.curl.connect_timeout_ms'])]
    #[TestWith([['curl' => ['connect_timeout_ms' => -1]], 'connections.default.curl.connect_timeout_ms'])]
    #[TestWith([['curl' => ['timeout_ms' => 1.5]], 'connections.default.curl.timeout_ms'])]
    #[TestWith([['curl' => ['timeout_ms' => -1]], 'connections.default.curl.timeout_ms'])]
    #[TestWith([['curl' => ['compression' => 'gzip']], 'connections.default.curl.compression'])]
    #[TestWith([['curl' => ['proxy' => []]], 'connections.default.curl.proxy'])]
    #[TestWith([['curl' => ['ca_info_path' => []]], 'connections.default.curl.ca_info_path'])]
    #[TestWith([['curl' => ['ssl_cert_path' => []]], 'connections.default.curl.ssl_cert_path'])]
    #[TestWith([['curl' => ['ssl_key_path' => []]], 'connections.default.curl.ssl_key_path'])]
    #[TestWith([['curl' => ['ssl_verify_peer' => 'no']], 'connections.default.curl.ssl_verify_peer'])]
    #[TestWith([['curl' => ['ssl_verify_host' => 2]], 'connections.default.curl.ssl_verify_host'])]
    #[TestWith([['curl' => ['connect_timeout' => 5]], 'connections.default.curl'])]
    #[TestWith([['curl' => ['ssl_key_path' => '/client.key']], 'connections.default.curl'])]
    #[TestWith([['settings' => ['max_threads' => []]], 'connections.default.settings.max_threads'])]
    #[TestWith([['transport' => 'native'], 'connections.default.transport'])]
    #[TestWith([['lazy' => true], 'connections.default'])]
    public function test_wrong_key_or_value_names_the_connection(array $connection, string $path): void
    {
        $this->expectException(InvalidConfigurationException::class);
        $this->expectExceptionMessageIsOrContains('"flow_clickhouse.' . $path . '"');

        new ConfigurationContext()->connection(['dsn' => 'http://localhost', ...$connection]);
    }
}
