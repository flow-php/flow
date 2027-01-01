<?php

declare(strict_types=1);

namespace Flow\ETL\Tests\Unit\Runtime\Read;

use Flow\ETL\Foundation\StageName;
use Flow\ETL\IO\Extractor\File\FileSplit;
use Flow\ETL\Runtime\Executor\RunCounts;
use Flow\ETL\Runtime\Metrics\SourceStatistics;
use Flow\ETL\Runtime\Read\BroadcastSide;
use Flow\ETL\Tests\Context\RowsStorageContext;
use Flow\ETL\Tests\Context\ScratchBuckets;
use Flow\ETL\Tests\Double\CountingExtractor;
use Flow\ETL\Tests\Double\EndsOnReleaseLauncher;
use Flow\ETL\Tests\Double\FixedSplitsExtractor;
use Flow\ETL\Tests\Double\RecordingHeartbeat;
use Flow\ETL\Tests\Double\RecordingSplittableExtractor;
use Flow\ETL\Tests\Double\WorkerPeakLauncher;
use Flow\ETL\Tests\Mother\HashJoinMother;
use Flow\ETL\Tests\Mother\PhysicalPlanMother;
use Flow\ETL\Values\Join\JoinType;
use Flow\ETL\Values\Memory\MemoryLimit;
use Flow\ETL\Values\Memory\Unit;
use Flow\ETL\Values\Rows;
use Generator;
use LogicException;
use PHPUnit\Framework\TestCase;

use function array_fill;
use function array_map;
use function Flow\ETL\DSL\array_to_rows;
use function Flow\ETL\DSL\config_builder;
use function Flow\ETL\DSL\flow_context;
use function Flow\ETL\DSL\from_sequence_number;
use function Flow\ETL\DSL\int_schema;
use function Flow\ETL\DSL\join_on;
use function Flow\ETL\DSL\schema;
use function Flow\ETL\DSL\str_schema;
use function Flow\Filesystem\DSL\path;
use function getenv;
use function ini_get;
use function ini_set;
use function iterator_to_array;
use function memory_get_usage;
use function putenv;
use function range;
use function str_repeat;

final class BroadcastSideTest extends TestCase
{
    public ScratchBuckets $scratch;

    protected function setUp(): void
    {
        $this->scratch = ScratchBuckets::create('broadcast-side', 7);
    }

    protected function tearDown(): void
    {
        $this->scratch->remove();
    }

    public function test_a_small_right_side_is_written_once(): void
    {
        $right = new CountingExtractor(
            schema(int_schema('k', true), str_schema('r')),
            array_to_rows(
                [['k' => 1, 'r' => 'x'], ['k' => null, 'r' => 'y']],
                schema(int_schema('k', true), str_schema('r')),
            ),
            array_to_rows([['k' => 3, 'r' => 'z']], schema(int_schema('k', true), str_schema('r'))),
        );
        $counts = new RunCounts();
        static::assertTrue(new BroadcastSide($this->scratch->storage)->write(
            HashJoinMother::resident(join_on(['k' => 'k']), JoinType::inner),
            PhysicalPlanMother::reading($right),
            Unit::fromMb(10),
            'broadcast-r',
            flow_context(),
            $counts,
        ));
        static::assertSame(1, $right->extractCalls);
        static::assertSame(
            [['CountingExtractor', 3, true]],
            array_map(static fn(SourceStatistics $source): array => [
                $source->extractor,
                $source->rows,
                $source->complete,
            ], $counts->statistics()),
        );
        static::assertSame(
            [['k' => 1, 'r' => 'x'], ['k' => 3, 'r' => 'z']],
            RowsStorageContext::rows($this->scratch->storage->get('broadcast-r')),
        );
    }

    public function test_a_right_side_larger_than_its_limit_is_abandoned_although_each_batch_fits(): void
    {
        static::assertFalse(new BroadcastSide($this->scratch->storage)->write(
            HashJoinMother::resident(join_on(['k' => 'k']), JoinType::inner),
            PhysicalPlanMother::reading(from_sequence_number('k', 1, 300_000)),
            Unit::fromMb(1),
            'broadcast-r',
            flow_context(),
        ));
        static::assertSame([], RowsStorageContext::rows($this->scratch->storage->get('broadcast-r')));
    }

    public function test_a_right_side_under_its_limit_is_written_whole(): void
    {
        static::assertTrue(new BroadcastSide($this->scratch->storage)->write(
            HashJoinMother::resident(join_on(['k' => 'k']), JoinType::inner),
            PhysicalPlanMother::reading(from_sequence_number('k', 1, 20_000)),
            Unit::fromMb(1),
            'broadcast-r',
            flow_context(),
        ));
        static::assertSame(
            array_map(static fn(int $k): array => ['k' => $k], range(1, 20_000)),
            RowsStorageContext::rows($this->scratch->storage->get('broadcast-r')),
        );
    }

    public function test_an_empty_right_side_fits_and_writes_no_rows(): void
    {
        static::assertTrue(new BroadcastSide($this->scratch->storage)->write(
            HashJoinMother::resident(join_on(['k' => 'k']), JoinType::inner),
            PhysicalPlanMother::reading(new CountingExtractor(schema(int_schema('k'), str_schema('r')))),
            Unit::fromMb(1),
            'broadcast-r',
            flow_context(),
        ));
        static::assertSame([], RowsStorageContext::rows($this->scratch->storage->get('broadcast-r')));
    }

    public function test_a_large_right_side_is_abandoned(): void
    {
        $batch = array_to_rows(
            array_map(static fn(int $k): array => ['k' => $k, 'r' => str_repeat('x', 1000)], range(1, 1000)),
            schema(int_schema('k'), str_schema('r')),
        );
        $right = new CountingExtractor(
            schema(int_schema('k'), str_schema('r')),
            ...array_map(static fn(int $i): Rows => $batch, range(1, 50)),
        );
        $counts = new RunCounts();
        static::assertFalse(new BroadcastSide($this->scratch->storage)->write(
            HashJoinMother::resident(join_on(['k' => 'k']), JoinType::inner),
            PhysicalPlanMother::reading($right),
            Unit::fromBytes(1),
            'broadcast-r',
            flow_context(),
            $counts,
        ));
        static::assertLessThan(50, $right->batchesYielded);
        static::assertSame([], $counts->statistics());
        static::assertSame([], RowsStorageContext::rows($this->scratch->storage->get('broadcast-r')));
    }

    public function test_a_right_side_under_its_limit_is_abandoned_when_the_process_is_over_its_cap(): void
    {
        $batch = array_to_rows(
            array_map(static fn(int $k): array => ['k' => $k, 'r' => str_repeat('x', 1000)], range(1, 1000)),
            schema(int_schema('k'), str_schema('r')),
        );
        $right = new CountingExtractor(
            schema(int_schema('k'), str_schema('r')),
            ...array_map(static fn(int $i): Rows => $batch, range(1, 50)),
        );
        $memoryLimit = ini_get('memory_limit');
        $maxMemory = getenv(MemoryLimit::ENV);
        static::assertNotFalse(
            ini_set('memory_limit', (string) (memory_get_usage(true) + Unit::fromMb(512)->inBytes())),
            'PHP refuses a memory_limit under the heap it already holds',
        );
        putenv(MemoryLimit::ENV . '=16K');

        try {
            $fits = new BroadcastSide($this->scratch->storage)->write(
                HashJoinMother::resident(join_on(['k' => 'k']), JoinType::inner),
                PhysicalPlanMother::reading($right),
                Unit::fromGb(1),
                'broadcast-r',
                flow_context(),
            );
        } finally {
            ini_set('memory_limit', $memoryLimit);
            putenv($maxMemory === false ? MemoryLimit::ENV : MemoryLimit::ENV . '=' . $maxMemory);
        }

        static::assertFalse($fits);
        static::assertLessThan(50, $right->batchesYielded);
    }

    public function test_an_abandoned_right_side_keeps_the_peaks_of_its_workers_and_none_of_its_rows(): void
    {
        $rows = array_to_rows(
            array_map(static fn(int $k): array => ['k' => $k, 'r' => str_repeat('x', 1000)], range(1, 1000)),
            schema(int_schema('k'), str_schema('r')),
        );
        $right = new FixedSplitsExtractor(
            new RecordingSplittableExtractor($rows->schema(), array_fill(0, 50, $rows))->reader(),
            [new FileSplit(path('memory://right'), 0, null)],
        );
        $counts = new RunCounts();

        static::assertFalse(new BroadcastSide($this->scratch->storage)->write(
            HashJoinMother::resident(join_on(['k' => 'k']), JoinType::inner),
            PhysicalPlanMother::reading($right),
            Unit::fromBytes(1),
            'broadcast-r',
            flow_context(config_builder()->launcher(new WorkerPeakLauncher(101, 40_000_000))->build()),
            $counts,
        ));
        static::assertSame([], $counts->statistics());
        static::assertEquals([Unit::fromBytes(40_000_000)], $counts->processes(Unit::fromMb(10))->workers);
    }

    public function test_a_small_right_side_keeps_the_peaks_of_its_workers(): void
    {
        $rows = array_to_rows([['k' => 1, 'r' => 'x']], schema(int_schema('k'), str_schema('r')));
        $right = new FixedSplitsExtractor(
            new RecordingSplittableExtractor($rows->schema(), [$rows])->reader(),
            [new FileSplit(path('memory://right'), 0, null)],
        );
        $counts = new RunCounts();

        static::assertTrue(new BroadcastSide($this->scratch->storage)->write(
            HashJoinMother::resident(join_on(['k' => 'k']), JoinType::inner),
            PhysicalPlanMother::reading($right),
            Unit::fromMb(10),
            'broadcast-r',
            flow_context(config_builder()->launcher(new WorkerPeakLauncher(101, 40_000_000))->build()),
            $counts,
        ));
        static::assertEquals([Unit::fromBytes(40_000_000)], $counts->processes(Unit::fromMb(10))->workers);
    }

    public function test_an_abandoned_right_side_leaves_the_rows_read_where_they_were_before_it(): void
    {
        $batch = array_to_rows(
            array_map(static fn(int $k): array => ['k' => $k, 'r' => str_repeat('x', 1000)], range(1, 1000)),
            schema(int_schema('k'), str_schema('r')),
        );
        $context = flow_context(config_builder()->heartbeat(new RecordingHeartbeat(), everySeconds: 1)->build());
        $heartbeat = $context->config->heartbeat() ?? throw new LogicException('a heartbeat is configured');
        iterator_to_array(
            $heartbeat->reading(
                (static function (): Generator {
                    yield array_to_rows([['k' => 1], ['k' => 2], ['k' => 3]], schema(int_schema('k')));
                })(),
                $heartbeat->stage(StageName::read),
            ),
            false,
        );

        static::assertFalse(new BroadcastSide($this->scratch->storage)->write(
            HashJoinMother::resident(join_on(['k' => 'k']), JoinType::inner),
            PhysicalPlanMother::reading(
                new CountingExtractor(
                    schema(int_schema('k'), str_schema('r')),
                    ...array_map(static fn(int $i): Rows => $batch, range(1, 50)),
                ),
            ),
            Unit::fromBytes(1),
            'broadcast-r',
            $context,
        ));
        static::assertSame(3, $heartbeat->rowsRead());
    }

    public function test_rows_a_launch_reports_when_an_abandoned_right_side_releases_it_are_unread_too(): void
    {
        $rows = array_to_rows(
            array_map(static fn(int $k): array => ['k' => $k, 'r' => str_repeat('x', 1000)], range(1, 1000)),
            schema(int_schema('k'), str_schema('r')),
        );
        $context = flow_context(
            config_builder()
                ->heartbeat(new RecordingHeartbeat(), everySeconds: 1)
                ->launcher(new EndsOnReleaseLauncher($rows, 50))
                ->build(),
        );
        $heartbeat = $context->config->heartbeat() ?? throw new LogicException('a heartbeat is configured');
        iterator_to_array(
            $heartbeat->reading(
                (static function (): Generator {
                    yield array_to_rows([['k' => 1], ['k' => 2], ['k' => 3]], schema(int_schema('k')));
                })(),
                $heartbeat->stage(StageName::read),
            ),
            false,
        );

        static::assertFalse(new BroadcastSide($this->scratch->storage)->write(
            HashJoinMother::resident(join_on(['k' => 'k']), JoinType::inner),
            PhysicalPlanMother::reading(new FixedSplitsExtractor(
                new RecordingSplittableExtractor($rows->schema(), [$rows])->reader(),
                [new FileSplit(path('memory://right'), 0, null)],
            )),
            Unit::fromBytes(1),
            'broadcast-r',
            $context,
        ));
        static::assertSame(3, $heartbeat->rowsRead());
    }

    public function test_a_fitting_right_side_keeps_its_rows_read(): void
    {
        $context = flow_context(config_builder()->heartbeat(new RecordingHeartbeat(), everySeconds: 1)->build());
        $heartbeat = $context->config->heartbeat() ?? throw new LogicException('a heartbeat is configured');
        iterator_to_array(
            $heartbeat->reading(
                (static function (): Generator {
                    yield array_to_rows([['k' => 1], ['k' => 2], ['k' => 3]], schema(int_schema('k')));
                })(),
                $heartbeat->stage(StageName::read),
            ),
            false,
        );

        static::assertTrue(new BroadcastSide($this->scratch->storage)->write(
            HashJoinMother::resident(join_on(['k' => 'k']), JoinType::inner),
            PhysicalPlanMother::reading(
                new CountingExtractor(
                    schema(int_schema('k'), str_schema('r')),
                    array_to_rows(
                        [['k' => 1, 'r' => 'x'], ['k' => 2, 'r' => 'y']],
                        schema(int_schema('k'), str_schema('r')),
                    ),
                ),
            ),
            Unit::fromMb(10),
            'broadcast-r',
            $context,
        ));
        static::assertSame(5, $heartbeat->rowsRead());
    }
}
