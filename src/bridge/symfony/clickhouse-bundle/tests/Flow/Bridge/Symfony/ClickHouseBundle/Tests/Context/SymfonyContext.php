<?php

declare(strict_types=1);

namespace Flow\Bridge\Symfony\ClickHouseBundle\Tests\Context;

use Flow\Bridge\Symfony\ClickHouseBundle\Tests\Fixtures\Controller\QueryController;
use Flow\Bridge\Symfony\ClickHouseBundle\Tests\Fixtures\TestKernel;
use Flow\ClickHouse\Client\Client;
use Flow\ClickHouse\Migrations\Store\ExecutedMigration;
use Flow\ClickHouse\Migrations\Store\MigrationStore;
use LogicException;
use PHPUnit\Framework\Assert;
use Psr\Log\NullLogger;
use Symfony\Bundle\FrameworkBundle\FrameworkBundle;
use Symfony\Bundle\TwigBundle\TwigBundle;
use Symfony\Bundle\WebProfilerBundle\WebProfilerBundle;
use Symfony\Component\DependencyInjection\ContainerBuilder;
use Symfony\Component\DependencyInjection\ContainerInterface;
use Symfony\Component\DependencyInjection\Reference;
use Symfony\Component\Filesystem\Filesystem;
use Symfony\Component\HttpFoundation\Request;
use Symfony\Component\HttpFoundation\Response;

use function dirname;
use function Flow\ClickHouse\DSL\clickhouse_catalog;
use function Flow\ClickHouse\DSL\clickhouse_client;
use function Flow\ClickHouse\DSL\clickhouse_column;
use function Flow\ClickHouse\DSL\clickhouse_connection_dsn;
use function Flow\ClickHouse\DSL\clickhouse_curl_transport;
use function Flow\ClickHouse\DSL\clickhouse_database;
use function Flow\ClickHouse\DSL\clickhouse_table;
use function Flow\ClickHouse\DSL\clickhouse_table_options;
use function Flow\Types\DSL\type_instance_of;
use function getenv;

final class SymfonyContext
{
    private ?TestKernel $kernel = null;

    /**
     * @param array<string, mixed> $config of flow_clickhouse
     * @param null|callable(ContainerBuilder): void $configurator
     */
    public function boot(array $config, ?callable $configurator = null): void
    {
        $this->shutdown();

        $this->kernel = new TestKernel($config, $configurator);
        $this->kernel->boot();
    }

    /**
     * @param array<string, mixed> $migrations keys of flow_clickhouse.migrations
     * @param null|callable(ContainerBuilder): void $configurator
     */
    public function bootForCommands(
        string $database,
        string $directory,
        array $migrations = [],
        ?callable $configurator = null,
    ): void {
        $this->boot([
            'connections' => [
                'default' => ['dsn' => '%env(CLICKHOUSE_URL)%', 'database' => $database],
                'system' => ['dsn' => '%env(CLICKHOUSE_URL)%', 'database' => 'system'],
            ],
            'migrations' => ['enabled' => true, 'directory' => $directory, ...$migrations],
            'catalog_providers' => [
                [
                    'catalog' => clickhouse_catalog([
                        clickhouse_database($database, [
                            clickhouse_table(
                                'orders',
                                [clickhouse_column('id', 'UInt64')],
                                clickhouse_table_options(orderBy: ['id']),
                            ),
                        ]),
                    ])->normalize(),
                ],
            ],
        ], $configurator);
    }

    /**
     * @param array<string, mixed> $migrations keys of flow_clickhouse.migrations
     * @param null|callable(ContainerBuilder): void $configurator
     */
    public function bootWithMigrations(array $migrations = [], ?callable $configurator = null): void
    {
        $this->boot([
            'connections' => [
                'shop' => ['dsn' => 'http://localhost/shop'],
                'reports' => ['dsn' => 'http://localhost/reports'],
            ],
            'catalog_providers' => [['catalog' => ['databases' => [['name' => 'shop']]]]],
            'migrations' => ['enabled' => true, ...$migrations],
        ], $configurator);
    }

    /**
     * @param array<string, mixed> $config of flow_clickhouse, over the connection and the forced profiler
     */
    public function bootWithProfiler(string $table, array $config = []): void
    {
        $this->shutdown();

        $this->kernel = new TestKernel(
            [
                'connections' => ['default' => ['dsn' => '%env(CLICKHOUSE_URL)%']],
                'profiler' => ['enabled' => true],
                ...$config,
            ],
            static function (ContainerBuilder $container) use ($table): void {
                $container->loadFromExtension('framework', [
                    'secret' => 'test',
                    'http_method_override' => false,
                    'handle_all_throwables' => true,
                    'router' => [
                        'utf8' => true,
                        'resource' => dirname(__DIR__) . '/Fixtures/config/profiler_routes.php',
                    ],
                    'profiler' => ['enabled' => true, 'collect' => true],
                ]);
                $container->loadFromExtension('twig', ['strict_variables' => true]);
                $container->loadFromExtension('web_profiler', ['toolbar' => false]);
                $container
                    ->register(QueryController::class, QueryController::class)
                    ->setArguments([new Reference('flow.clickhouse.default.client'), $table])
                    ->setPublic(true);
                $container->setAlias('test.profiler', 'profiler')->setPublic(true);
                // the default logger of the framework prints a failed request to stderr
                $container->register('logger', NullLogger::class);
            },
            [new FrameworkBundle(), new TwigBundle(), new WebProfilerBundle()],
        );
        $this->kernel->boot();
    }

    public function container(): ContainerInterface
    {
        return ($this->kernel ?? throw new LogicException(
            'Kernel has not been booted. Call boot() first.',
        ))->getContainer();
    }

    public function handle(string $uri): Response
    {
        $kernel = $this->kernel ?? throw new LogicException('Kernel has not been booted. Call boot() first.');
        $request = Request::create($uri);
        $response = $kernel->handle($request);
        $kernel->terminate($request, $response);

        return $response;
    }

    public function recordMigration(ExecutedMigration ...$rows): void
    {
        $store = $this->service(MigrationStore::class, MigrationStore::class);
        $store->initialize();

        foreach ($rows as $row) {
            $store->record($row);
        }
    }

    public function server(): Client
    {
        $dsn = getenv('CLICKHOUSE_URL');

        if ($dsn === false || $dsn === '') {
            Assert::fail('CLICKHOUSE_URL environment variable is not set');
        }

        return clickhouse_client(clickhouse_curl_transport(clickhouse_connection_dsn($dsn)));
    }

    /**
     * @template T of object
     *
     * @param class-string<T> $class
     *
     * @return T
     */
    public function service(string $id, string $class): object
    {
        return type_instance_of($class)->assert($this->container()->get($id));
    }

    public function shutdown(): void
    {
        if ($this->kernel === null) {
            return;
        }

        $directory = dirname($this->kernel->getCacheDir());

        $this->kernel->shutdown();
        $this->kernel = null;

        new Filesystem()->remove($directory);
    }
}
