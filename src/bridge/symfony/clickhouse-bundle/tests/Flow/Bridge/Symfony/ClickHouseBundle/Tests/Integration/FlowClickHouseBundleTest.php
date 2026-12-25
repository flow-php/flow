<?php

declare(strict_types=1);

namespace Flow\Bridge\Symfony\ClickHouseBundle\Tests\Integration;

use Flow\Bridge\Symfony\ClickHouseBundle\Tests\Context\SymfonyContext;
use Flow\Bridge\Symfony\ClickHouseBundle\Tests\Fixtures\AttributeTestCatalogProvider;
use Flow\ClickHouse\Client\Client;
use Flow\ClickHouse\Client\ConnectionParameters;
use Flow\ClickHouse\Client\CurlOptions;
use Flow\ClickHouse\Client\CurlTransport;
use Flow\ClickHouse\Client\RowMapper;
use Flow\ClickHouse\Client\RowMapper\Context;
use Flow\ClickHouse\Client\Telemetry\ClickHouseTelemetryConfig;
use Flow\ClickHouse\Client\Telemetry\TraceableTransport;
use Flow\ClickHouse\Exception\QueryException;
use Flow\ClickHouse\Schema\Catalog;
use Flow\ClickHouse\Schema\Database;
use Flow\ClickHouse\Schema\ManualCatalogProvider;
use Flow\ClickHouse\Schema\TypesMap;
use Flow\Telemetry\Provider\Clock\SystemClock;
use Flow\Telemetry\Resource;
use Flow\Telemetry\Telemetry;
use InvalidArgumentException;
use PHPUnit\Framework\Attributes\RequiresPhpExtension;
use PHPUnit\Framework\Attributes\TestWith;
use PHPUnit\Framework\TestCase;
use Symfony\Component\Console\Command\Command;
use Symfony\Component\Console\Exception\InvalidOptionException;
use Symfony\Component\Console\Tester\CommandTester;
use Symfony\Component\DependencyInjection\ContainerBuilder;
use Symfony\Component\DependencyInjection\Definition;

use function Flow\ClickHouse\DSL\clickhouse_catalog;
use function Flow\ClickHouse\DSL\clickhouse_client;
use function Flow\ClickHouse\DSL\clickhouse_column;
use function Flow\ClickHouse\DSL\clickhouse_curl_options;
use function Flow\ClickHouse\DSL\clickhouse_database;
use function Flow\ClickHouse\DSL\clickhouse_table;
use function Flow\ClickHouse\DSL\clickhouse_table_options;
use function Flow\ClickHouse\DSL\clickhouse_telemetry_options;

final class FlowClickHouseBundleTest extends TestCase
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

    public function test_catalog_of_all_providers_is_in_the_client_of_each_connection(): void
    {
        $yaml = clickhouse_database('yaml', [
            clickhouse_table('orders', [clickhouse_column('id', 'UInt64')], clickhouse_table_options(orderBy: ['id'])),
        ]);

        $this->context->boot([
            'connections' => [
                'shop' => ['dsn' => 'http://localhost/shop'],
                'reports' => ['dsn' => 'http://localhost/reports', 'context' => ['currency' => 'EUR']],
            ],
            'catalog_providers' => [
                ['catalog_provider_id' => 'test.catalog_provider'],
                ['catalog' => clickhouse_catalog([$yaml])->normalize()],
            ],
        ], static function (ContainerBuilder $container): void {
            $container
                ->register('test.attribute_provider', AttributeTestCatalogProvider::class)
                ->setAutoconfigured(true);
            $container
                ->register('test.catalog_provider', ManualCatalogProvider::class)
                ->setArguments([
                    new Definition(Catalog::class, [[new Definition(Database::class, ['service'])]]),
                ]);
        });

        $catalog = $this->context->service('flow.clickhouse.catalog', Catalog::class);
        $shop = $this->context->service('flow.clickhouse.shop.client', Client::class);
        $reports = $this->context->service('flow.clickhouse.reports.client', Client::class);

        static::assertEqualsCanonicalizing(
            [clickhouse_database('attribute'), clickhouse_database('service'), $yaml],
            $catalog->all(),
        );
        static::assertEquals(clickhouse_client($shop->transport(), new TypesMap(), [], $catalog), $shop);
        static::assertEquals(
            clickhouse_client($reports->transport(), new TypesMap(), ['currency' => 'EUR'], $catalog),
            $reports,
        );
    }

    public function test_client_has_no_catalog_without_a_provider(): void
    {
        $this->context->boot(['connections' => ['default' => ['dsn' => 'http://localhost']]]);

        $client = $this->context->service(Client::class, Client::class);

        static::assertFalse($this->context->container()->has('flow.clickhouse.catalog'));
        static::assertEquals(clickhouse_client($client->transport()), $client);
    }

    public function test_client_sends_the_settings_and_gives_the_context_to_a_mapper(): void
    {
        $this->context->boot([
            'connections' => [
                'default' => [
                    'dsn' => '%env(CLICKHOUSE_URL)%',
                    'settings' => ['max_execution_time' => 37],
                    'context' => ['currency' => 'EUR'],
                ],
            ],
        ]);

        static::assertSame(
            ['one' => 1, 'time' => '37', 'currency' => 'EUR'],
            $this->context->service(Client::class, Client::class)->fetchSingleInto(
                /** @implements RowMapper<array<string, mixed>> */
                new class implements RowMapper {
                    /**
                     * @return array<string, mixed>
                     */
                    public function map(array $row, Context $context): array
                    {
                        return [...$row, ...$context->all()];
                    }
                },
                "SELECT 1 AS one, toString(getSetting('max_execution_time')) AS time",
            ),
        );
    }

    #[RequiresPhpExtension('clickhouse')]
    public function test_client_of_the_extension_transport_reads_from_the_native_port(): void
    {
        $this->context->boot([
            'connections' => [
                'default' => ['dsn' => '%env(CLICKHOUSE_NATIVE_URL)%', 'transport' => 'extension'],
            ],
        ]);

        static::assertSame(
            [['one' => 1]],
            $this->context->service('flow.clickhouse.default.client', Client::class)->fetchAll('SELECT 1 AS one'),
        );
    }

    public function test_client_without_telemetry(): void
    {
        $this->context->boot(['connections' => ['default' => ['dsn' => 'http://localhost']]]);

        static::assertInstanceOf(
            CurlTransport::class,
            $this->context->service('flow.clickhouse.default.client', Client::class)->transport(),
        );
        static::assertFalse($this->context->container()->has('flow.clickhouse.default.telemetry.config'));
    }

    public function test_context_of_a_connection_resolves_services_and_parameters(): void
    {
        $this->context->boot([
            'connections' => [
                'default' => [
                    'dsn' => 'http://localhost',
                    'context' => [
                        'clock' => '@test.clock',
                        'handle' => '@@flow',
                        'currency' => 'EUR',
                        'region' => '%app.region%',
                    ],
                ],
            ],
        ], static function (ContainerBuilder $container): void {
            $container->setParameter('app.region', 'eu');
            $container->register('test.clock', SystemClock::class)->setPublic(true);
        });

        $client = $this->context->service(Client::class, Client::class);

        static::assertEquals(clickhouse_client($client->transport(), new TypesMap(), [
            'clock' => $this->context->service('test.clock', SystemClock::class),
            'handle' => '@flow',
            'currency' => 'EUR',
            'region' => 'eu',
        ]), $client);
    }

    public function test_curl_options_arrive_in_the_transport_options(): void
    {
        $this->context->boot([
            'connections' => [
                'default' => [
                    'dsn' => 'http://localhost',
                    'curl' => [
                        'connect_timeout_ms' => 1000,
                        'timeout_ms' => 60_000,
                        'compression' => true,
                        'proxy' => 'http://proxy:3128',
                        'ca_info_path' => '/ca.pem',
                        'ssl_cert_path' => '/client.pem',
                        'ssl_key_path' => '/client.key',
                        'ssl_verify_peer' => false,
                        'ssl_verify_host' => false,
                    ],
                ],
            ],
        ]);

        static::assertEquals(
            clickhouse_curl_options()
                ->withConnectTimeout(1000)
                ->withTimeout(60_000)
                ->withCompression()
                ->withProxy('http://proxy:3128')
                ->withCaInfo('/ca.pem')
                ->withSslCertificate('/client.pem', '/client.key')
                ->withSslVerification(false, false),
            $this->context->service('flow.clickhouse.default.curl_options', CurlOptions::class),
        );
    }

    public function test_curl_options_that_are_not_set_keep_the_library_default(): void
    {
        $this->context->boot([
            'connections' => [
                'default' => [
                    'dsn' => 'http://localhost',
                    'curl' => ['ssl_verify_host' => false, 'compression' => false, 'proxy' => null],
                ],
            ],
        ]);

        static::assertEquals(
            clickhouse_curl_options()->withSslVerification(true, false),
            $this->context->service('flow.clickhouse.default.curl_options', CurlOptions::class),
        );
    }

    public function test_error_of_the_dsn_names_the_connection(): void
    {
        $this->context->boot([
            'connections' => [
                'shop' => ['dsn' => 'http://localhost/shop'],
                'reports' => ['dsn' => 'localhost/reports'],
            ],
        ]);

        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessageIsOrContains('ClickHouse connection "reports": The ClickHouse DSN must start');

        $this->context->service('flow.clickhouse.reports.client', Client::class);
    }

    #[TestWith(['database_create', []])]
    #[TestWith(['sql_run', ['sql' => 'SELECT 1']])]
    #[TestWith(['sql_format', ['sql' => 'SELECT 1']])]
    public function test_failed_connection_shows_no_password(string $command, array $input): void
    {
        $this->context->boot(['connections' => ['default' => ['dsn' => 'http://app:s3cret-word@127.0.0.1:1/shop']]]);

        $tester = new CommandTester($this->context->service("flow.clickhouse.command.{$command}", Command::class));

        try {
            $tester->execute($input);
            $text = $tester->getDisplay();
        } catch (QueryException $exception) {
            $text = $exception->getMessage() . $exception->getTraceAsString();
        }

        static::assertStringContainsString('Cannot connect to ClickHouse at http://127.0.0.1:1', $text);
        static::assertStringNotContainsString('s3cret-word', $text);
    }

    public function test_first_connection_has_the_aliases(): void
    {
        $this->context->boot([
            'connections' => [
                'shop' => ['dsn' => 'http://localhost/shop'],
                'reports' => ['dsn' => 'http://localhost/reports'],
            ],
        ]);

        $shop = $this->context->service('flow.clickhouse.shop.client', Client::class);
        $reports = $this->context->service('flow.clickhouse.reports.client', Client::class);

        static::assertSame($shop, $this->context->service(Client::class, Client::class));
        static::assertSame(
            $this->context->service('flow.clickhouse.shop.connection_parameters', ConnectionParameters::class),
            $this->context->service(ConnectionParameters::class, ConnectionParameters::class),
        );
        static::assertSame('shop', $shop->parameters()->database());
        static::assertSame('reports', $reports->parameters()->database());
    }

    public function test_overrides_of_the_dsn(): void
    {
        $this->context->boot([
            'connections' => [
                'default' => [
                    'dsn' => 'http://app:secret@localhost:8123/shop',
                    'database' => 'reports',
                    'database_suffix' => '_test',
                    'host' => 'clickhouse',
                    'port' => 8124,
                    'user' => 'reader',
                    'password' => 'other',
                ],
            ],
        ]);

        $parameters = $this->context->service(ConnectionParameters::class, ConnectionParameters::class);

        static::assertSame('reports_test', $parameters->database());
        static::assertSame('clickhouse', $parameters->host());
        static::assertSame(8124, $parameters->port());
        static::assertSame('reader', $parameters->user());
        static::assertSame('other', $parameters->password());
    }

    public function test_telemetry_with_an_own_clock(): void
    {
        $this->context->boot([
            'connections' => [
                'default' => [
                    'dsn' => 'http://localhost',
                    'telemetry' => ['service_id' => 'test.telemetry', 'clock_service_id' => 'test.clock'],
                ],
            ],
        ], static function (ContainerBuilder $container): void {
            $container->setDefinition('test.telemetry', new Definition(Telemetry::class)
                ->setFactory('Flow\Telemetry\DSL\telemetry')
                ->setArguments([new Definition(Resource::class)->setFactory([Resource::class, 'create'])]));
            $container->register('test.clock', SystemClock::class);
        });

        static::assertSame(
            $this->context->service('test.clock', SystemClock::class),
            $this->context->service(
                'flow.clickhouse.default.telemetry.config',
                ClickHouseTelemetryConfig::class,
            )->clock,
        );
        static::assertFalse($this->context->container()->has('flow.clickhouse.default.telemetry.clock'));
    }

    public function test_telemetry_with_the_default_clock(): void
    {
        $this->context->boot([
            'connections' => [
                'default' => [
                    'dsn' => 'http://localhost',
                    'telemetry' => [
                        'service_id' => 'test.telemetry',
                        'trace_queries' => false,
                        'collect_metrics' => false,
                        'log_queries' => true,
                        'max_query_length' => 500,
                        'include_parameters' => true,
                        'max_parameters' => 5,
                        'max_parameter_length' => 50,
                    ],
                ],
            ],
        ], static function (ContainerBuilder $container): void {
            $container->setDefinition('test.telemetry', new Definition(Telemetry::class)
                ->setFactory('Flow\Telemetry\DSL\telemetry')
                ->setArguments([new Definition(Resource::class)->setFactory([Resource::class, 'create'])]));
        });

        $client = $this->context->service('flow.clickhouse.default.client', Client::class);
        $config = $this->context->service('flow.clickhouse.default.telemetry.config', ClickHouseTelemetryConfig::class);

        static::assertInstanceOf(TraceableTransport::class, $client->transport());
        static::assertSame($client, $this->context->service(Client::class, Client::class));
        static::assertInstanceOf(SystemClock::class, $config->clock);
        static::assertSame($this->context->service('test.telemetry', Telemetry::class), $config->telemetry);
        static::assertEquals(clickhouse_telemetry_options(false, false, true, 500, true, 5, 50), $config->options);
    }

    /**
     * @param array<string, string> $input
     */
    #[TestWith(['database_create', []])]
    #[TestWith(['database_drop', []])]
    #[TestWith(['sql_format', ['sql' => 'SELECT 1']])]
    #[TestWith(['sql_run', ['sql' => 'SELECT 1']])]
    public function test_unknown_connection_of_a_command(string $command, array $input): void
    {
        $this->context->boot([
            'connections' => [
                'shop' => ['dsn' => 'http://localhost/shop'],
                'reports' => ['dsn' => 'http://localhost/reports'],
            ],
        ]);

        $this->expectException(InvalidOptionException::class);
        $this->expectExceptionMessageIs(
            'ClickHouse connection "nope" does not exist. The connections of flow_clickhouse are: shop, reports.',
        );

        new CommandTester($this->context->service("flow.clickhouse.command.{$command}", Command::class))->execute([
            ...$input,
            '--connection' => 'nope',
        ]);
    }

    public function test_values_from_the_environment(): void
    {
        $this->context->boot([
            'connections' => [
                'default' => [
                    'dsn' => '%env(TEST_DSN)%',
                    'host' => '%env(default::TEST_MISSING_HOST)%',
                    'port' => '%env(int:TEST_PORT)%',
                    'curl' => ['timeout_ms' => '%env(int:TEST_TIMEOUT)%'],
                ],
            ],
        ], static function (ContainerBuilder $container): void {
            $container->setParameter('env(TEST_DSN)', 'http://localhost:8123/shop');
            $container->setParameter('env(TEST_PORT)', '8124');
            $container->setParameter('env(TEST_TIMEOUT)', '700');
        });

        $parameters = $this->context->service(ConnectionParameters::class, ConnectionParameters::class);

        static::assertSame('localhost', $parameters->host());
        static::assertSame(8124, $parameters->port());
        static::assertSame('shop', $parameters->database());
        static::assertSame(
            700,
            $this->context->service('flow.clickhouse.default.curl_options', CurlOptions::class)->timeoutMs(),
        );
    }
}
