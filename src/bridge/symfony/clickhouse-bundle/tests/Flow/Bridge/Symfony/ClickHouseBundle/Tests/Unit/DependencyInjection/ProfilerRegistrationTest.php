<?php

declare(strict_types=1);

namespace Flow\Bridge\Symfony\ClickHouseBundle\Tests\Unit\DependencyInjection;

use Flow\Bridge\Symfony\ClickHouseBundle\Profiler\ExplainQueryController;
use Flow\Bridge\Symfony\ClickHouseBundle\Profiler\FlowClickHouseDataCollector;
use Flow\Bridge\Symfony\ClickHouseBundle\Profiler\QueryRecorder;
use Flow\Bridge\Symfony\ClickHouseBundle\Profiler\RecordingTransport;
use Flow\Bridge\Symfony\ClickHouseBundle\Tests\Context\ConfigurationContext;
use Flow\ClickHouse\Client\Client;
use PHPUnit\Framework\TestCase;
use Symfony\Bundle\WebProfilerBundle\WebProfilerBundle;
use Symfony\Component\DependencyInjection\Definition;
use Symfony\Component\DependencyInjection\Exception\LogicException;
use Symfony\Component\DependencyInjection\Reference;

final class ProfilerRegistrationTest extends TestCase
{
    public function test_auto_enabled_when_web_profiler_registered_and_kernel_is_in_debug_mode(): void
    {
        $container = new ConfigurationContext()->load(
            ['connections' => ['default' => ['dsn' => 'http://localhost']]],
            debug: true,
            bundles: [WebProfilerBundle::class],
        );

        static::assertSame(
            QueryRecorder::class,
            $container->getDefinition('flow.clickhouse.profiler.query_recorder')->getClass(),
        );
        static::assertSame(
            [true, 1000, 1000, 100],
            $container->getDefinition('flow.clickhouse.profiler.query_recorder')->getArguments(),
        );
        static::assertSame(
            [[
                'id' => 'flow_clickhouse',
                'template' => '@FlowClickHouse/Collector/clickhouse.html.twig',
                'priority' => 240,
            ]],
            $container->getDefinition('flow.clickhouse.profiler.collector')->getTag('data_collector'),
        );
        static::assertSame(
            FlowClickHouseDataCollector::class,
            $container->getDefinition('flow.clickhouse.profiler.collector')->getClass(),
        );
        static::assertSame(
            RecordingTransport::class,
            $container->getDefinition('flow.clickhouse.default.transport.profiler')->getClass(),
        );
        static::assertSame(
            ['flow.clickhouse.default.transport', null, 0],
            $container->getDefinition('flow.clickhouse.default.transport.profiler')->getDecoratedService(),
        );
    }

    public function test_explain_controller_gets_the_clients_of_the_recorded_connections(): void
    {
        $container = new ConfigurationContext()->load(
            [
                'connections' => [
                    'default' => ['dsn' => 'http://localhost'],
                    'reports' => ['dsn' => 'http://localhost', 'profiler' => false],
                ],
            ],
            debug: true,
            bundles: [WebProfilerBundle::class],
        );

        static::assertEquals(
            [['default' => new Reference('flow.clickhouse.default.client')]],
            $container->getDefinition('flow.clickhouse.profiler.client_locator')->getArguments(),
        );
        static::assertEquals(
            [
                new Reference('twig'),
                new Reference('flow.clickhouse.profiler.client_locator'),
                new Reference('profiler'),
            ],
            $container->getDefinition(ExplainQueryController::class)->getArguments(),
        );
        static::assertTrue($container->getDefinition(ExplainQueryController::class)->isPublic());
    }

    public function test_migrations_panel_of_a_connection_that_is_not_recorded_reads_its_plain_transport(): void
    {
        $container = new ConfigurationContext()->load(
            [
                'connections' => [
                    'default' => ['dsn' => 'http://localhost'],
                    'reports' => ['dsn' => 'http://localhost', 'profiler' => false],
                ],
                'migrations' => ['enabled' => true, 'connection' => 'reports'],
            ],
            debug: true,
            bundles: [WebProfilerBundle::class],
        );

        static::assertFalse($container->hasDefinition('flow.clickhouse.reports.transport.profiler'));
        static::assertEquals(
            new Definition(Client::class, [new Reference('flow.clickhouse.reports.transport')]),
            $container->getDefinition('flow.clickhouse.profiler.migrations_configuration')->getArgument(0),
        );
    }

    public function test_auto_disabled_when_kernel_is_not_in_debug_mode(): void
    {
        $container = new ConfigurationContext()->load(
            ['connections' => ['default' => ['dsn' => 'http://localhost']]],
            debug: false,
            bundles: [WebProfilerBundle::class],
        );

        static::assertFalse($container->hasDefinition('flow.clickhouse.profiler.query_recorder'));
        static::assertFalse($container->hasDefinition('flow.clickhouse.default.transport.profiler'));
    }

    public function test_auto_disabled_when_web_profiler_bundle_is_absent_in_debug_mode(): void
    {
        static::assertFalse(
            new ConfigurationContext()
                ->load(['connections' => ['default' => ['dsn' => 'http://localhost']]], debug: true)
                ->hasDefinition('flow.clickhouse.profiler.query_recorder'),
        );
    }

    public function test_forcing_enabled_registers_without_debug_mode(): void
    {
        $container = new ConfigurationContext()->load(
            ['connections' => ['default' => ['dsn' => 'http://localhost']], 'profiler' => ['enabled' => true]],
            debug: false,
            bundles: [WebProfilerBundle::class],
        );

        static::assertTrue($container->hasDefinition('flow.clickhouse.profiler.query_recorder'));
        static::assertTrue($container->hasDefinition('flow.clickhouse.default.transport.profiler'));
    }

    public function test_forcing_enabled_without_the_web_profiler_bundle_fails(): void
    {
        $this->expectException(LogicException::class);
        $this->expectExceptionMessageIsOrContains(
            'flow_clickhouse.profiler.enabled is true but symfony/web-profiler-bundle is not registered in the kernel.',
        );

        new ConfigurationContext()->load([
            'connections' => ['default' => ['dsn' => 'http://localhost']],
            'profiler' => ['enabled' => true],
        ], debug: true);
    }

    public function test_forcing_disabled_skips_registration_in_debug_mode(): void
    {
        static::assertFalse(
            new ConfigurationContext()
                ->load(
                    ['connections' => ['default' => ['dsn' => 'http://localhost']], 'profiler' => ['enabled' => false]],
                    debug: true,
                    bundles: [WebProfilerBundle::class],
                )
                ->hasDefinition('flow.clickhouse.profiler.query_recorder'),
        );
    }

    public function test_limits_reach_the_recorder(): void
    {
        static::assertSame(
            [false, 5, 250, 3],
            new ConfigurationContext()
                ->load(
                    [
                        'connections' => ['default' => ['dsn' => 'http://localhost']],
                        'profiler' => [
                            'include_parameters' => false,
                            'max_queries' => 5,
                            'max_query_length' => 250,
                            'max_retained_parameters' => 3,
                        ],
                    ],
                    debug: true,
                    bundles: [WebProfilerBundle::class],
                )
                ->getDefinition('flow.clickhouse.profiler.query_recorder')
                ->getArguments(),
        );
    }

    public function test_connection_with_profiler_false_is_not_recorded(): void
    {
        $container = new ConfigurationContext()->load(
            [
                'connections' => [
                    'default' => ['dsn' => 'http://localhost'],
                    'reports' => ['dsn' => 'http://localhost', 'profiler' => false],
                ],
            ],
            debug: true,
            bundles: [WebProfilerBundle::class],
        );

        static::assertTrue($container->hasDefinition('flow.clickhouse.default.transport.profiler'));
        static::assertFalse($container->hasDefinition('flow.clickhouse.reports.transport.profiler'));
    }
}
