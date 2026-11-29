<?php

declare(strict_types=1);

namespace Flow\ETL\Tests\Unit\API\Config;

use Composer\InstalledVersions;
use Flow\ETL\Foundation\StageName;
use Flow\ETL\Runtime\Executor\Executor;
use Flow\ETL\Storage\Floe\FloeSerializer;
use Flow\ETL\Storage\MemoryRowsStorage;
use Flow\ETL\Tests\Double\RecordingHeartbeat;
use Flow\ETL\Tests\Double\SteppingClock;
use Flow\ETL\Tests\FlowTestCase;
use Flow\ETL\Values\Column\PhpBackend;

use function Flow\ETL\DSL\config_builder;
use function Flow\ETL\DSL\hash_repartition;
use function str_starts_with;
use function strlen;

final class ConfigBuilderTest extends FlowTestCase
{
    public function test_the_version_falls_back_to_the_monorepo_package(): void
    {
        static::assertSame(InstalledVersions::getPrettyVersion('flow-php/flow'), config_builder()->build()->version());
    }

    public function test_the_generated_id_is_the_prefix_and_32_random_characters(): void
    {
        $id = config_builder()->build()->id();

        static::assertTrue(str_starts_with($id, 'flow-php-'));
        static::assertSame(41, strlen($id));
    }

    public function test_an_executor_set_once_reaches_every_build(): void
    {
        $executor = new Executor();
        $builder = config_builder()->executor($executor);
        $builder->build();

        static::assertSame($executor, $builder->build()->executor());
    }

    public function test_a_serializer_and_a_name_reach_the_config(): void
    {
        $serializer = new FloeSerializer(new PhpBackend());
        $config = config_builder()->serializer($serializer)->name('orders')->build();

        static::assertSame($serializer, $config->serializer());
        static::assertSame('orders', $config->name());
    }

    public function test_a_repartition_algorithm_reaches_the_config(): void
    {
        $storage = new MemoryRowsStorage();

        static::assertSame(
            $storage,
            config_builder()->repartition(hash_repartition()->storage($storage))->build()->repartition->storage,
        );
    }

    public function test_a_heartbeat_to_the_parent_reports_stages_without_an_id(): void
    {
        $recording = new RecordingHeartbeat();
        $throttle = config_builder()
            ->clock(new SteppingClock())
            ->heartbeatToParent($recording, everySeconds: 1)
            ->build()
            ->heartbeat();

        $throttle?->started();
        $throttle?->stage(StageName::sort)->advanced(1);
        $throttle?->stage(StageName::sort)->advanced(1);

        static::assertNotSame([], $recording->pulses());
        static::assertNull($recording->pulses()[0]->stages[0]->id);
    }
}
