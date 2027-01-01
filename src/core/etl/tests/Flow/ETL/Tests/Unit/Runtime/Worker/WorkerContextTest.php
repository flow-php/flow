<?php

declare(strict_types=1);

namespace Flow\ETL\Tests\Unit\Runtime\Worker;

use Flow\ETL\Foundation\Describe\Description;
use Flow\ETL\Foundation\StageName;
use Flow\ETL\Runtime\Config;
use Flow\ETL\Runtime\ErrorHandler\IgnoreError;
use Flow\ETL\Runtime\Worker\WorkerContext;
use Flow\ETL\Tests\Context\DescribableFixtures;
use Flow\ETL\Tests\Context\DescribeRoundTrip;
use Flow\ETL\Tests\Double\RecordingErrorHandler;
use Flow\ETL\Tests\Double\RecordingHeartbeat;
use Flow\ETL\Tests\Double\SpySerializer;
use Flow\ETL\Tests\FlowTestCase;
use Flow\ETL\Values\Column\AdaptiveBackend;
use Flow\ETL\Values\Column\Backend;
use Flow\ETL\Values\Column\PhpBackend;
use ReflectionClass;
use ReflectionParameter;

use function array_map;
use function extension_loaded;
use function Flow\ETL\DSL\config_builder;
use function Flow\ETL\DSL\flow_context;
use function Flow\Types\DSL\type_instance_of;
use function sort;

final class WorkerContextTest extends FlowTestCase
{
    public function test_describe_round_trips(): void
    {
        $worker = WorkerContext::of(
            flow_context(config_builder()->backend(new PhpBackend())->build())->withErrorHandler(new IgnoreError()),
        );

        static::assertNotNull($worker);

        $rebuilt = DescribeRoundTrip::rebuilt($worker);

        static::assertEquals(new PhpBackend(), $rebuilt->backend);
    }

    public function test_the_serializer_never_travels_so_an_undescribable_one_still_ships_the_context(): void
    {
        $worker = WorkerContext::of(flow_context(config_builder()->serializer(new SpySerializer())->build()));

        static::assertNotNull($worker);
        static::assertArrayNotHasKey('serializer', $worker->describe()->data ?? []);
    }

    public function test_the_default_context_describes(): void
    {
        $worker = WorkerContext::of(flow_context());

        static::assertNotNull($worker);
        static::assertSame(
            AdaptiveBackend::class,
            type_instance_of(Description::class)->assert($worker->describe()?->data['backend'])->class,
        );
    }

    public function test_a_custom_error_handler_does_not_describe(): void
    {
        static::assertNull(WorkerContext::of(flow_context()->withErrorHandler(new RecordingErrorHandler())));
    }

    public function test_a_native_backend_reaches_the_worker(): void
    {
        if (!extension_loaded('flow_php')) {
            static::markTestSkipped('flow_php extension is not loaded');
        }

        static::assertInstanceOf(
            'Flow\ETL\Values\Column\RustBackend',
            type_instance_of(WorkerContext::class)->assert(WorkerContext::of(
                flow_context(
                    config_builder()
                        ->backend(
                            // the extension's native backend is unknown to the analyzer
                            type_instance_of(Backend::class)->assert(new ('Flow\ETL\Values\Column\RustBackend')()),
                        )
                        ->build(),
                ),
            ))->backend,
        );
    }

    public function test_the_rebuilt_context_carries_the_error_handler_class(): void
    {
        $worker = WorkerContext::of(flow_context()->withErrorHandler(new IgnoreError()));

        static::assertNotNull($worker);
        static::assertInstanceOf(
            IgnoreError::class,
            DescribeRoundTrip::rebuilt($worker)->flowContext(config_builder()->build())->errorHandler(),
        );
    }

    public function test_every_config_field_is_accounted_for_in_the_worker_context(): void
    {
        $crossing = ['backend'];
        $shippedInsideTheirShuffle = ['sort', 'grouping', 'join', 'repartition'];
        $parentOnly = [
            'id',
            'name',
            'version',
            'clock',
            'optimizer',
            'executor',
            'cache',
            'analyze',
            'telemetry',
            'serializer',
            'randomValueGenerator',
            'launcher',
        ];
        $builtInTheWorker = ['heartbeat'];
        $fields = array_map(
            static fn(ReflectionParameter $parameter): string => $parameter->getName(),
            new ReflectionClass(Config::class)->getConstructor()?->getParameters() ?? [],
        );
        $accounted = [...$crossing, ...$shippedInsideTheirShuffle, ...$parentOnly, ...$builtInTheWorker];
        sort($fields);
        sort($accounted);

        static::assertSame(
            $accounted,
            $fields,
            'A Config field a shipped step can read must cross in WorkerContext; one it cannot read is listed as parent-only here',
        );
    }

    public function test_a_context_of_a_run_with_heartbeats_carries_their_smallest_interval(): void
    {
        $context = flow_context(
            config_builder()
                ->heartbeat(new RecordingHeartbeat(), everySeconds: 2.0)
                ->heartbeat(new RecordingHeartbeat(), everySeconds: 0.5)
                ->build(),
        );
        $worker = WorkerContext::of($context, $context->config->progress()->stage(StageName::parallel));

        static::assertSame(0.5, $worker?->heartbeatSeconds);
    }

    public function test_a_worker_never_reports_faster_than_every_quarter_second(): void
    {
        $context = flow_context(config_builder()->heartbeat(new RecordingHeartbeat(), everySeconds: 0.1)->build());
        $worker = WorkerContext::of($context, $context->config->progress()->stage(StageName::parallel));

        static::assertSame(0.25, $worker?->heartbeatSeconds);
    }

    public function test_a_context_of_a_run_without_a_heartbeat_carries_no_interval(): void
    {
        $context = flow_context(config_builder()->build());

        static::assertNull(WorkerContext::of(
            $context,
            $context->config->progress()->stage(StageName::parallel),
        )?->heartbeatSeconds);
    }

    public function test_the_interval_survives_the_description(): void
    {
        $context = flow_context(config_builder()->heartbeat(new RecordingHeartbeat(), everySeconds: 0.75)->build());
        $worker = WorkerContext::of($context, $context->config->progress()->stage(StageName::parallel));

        static::assertNotNull($worker);
        static::assertSame(0.75, DescribeRoundTrip::rebuilt($worker)->heartbeatSeconds);
    }

    public function test_a_task_that_refers_to_a_reader_the_launch_does_not_carry_fails_with_the_key(): void
    {
        $this->expectExceptionMessageIsOrContains(
            'Task refers to shared reader 1, which the launch context does not carry',
        );

        DescribableFixtures::workerContext()->reader(1);
    }
}
