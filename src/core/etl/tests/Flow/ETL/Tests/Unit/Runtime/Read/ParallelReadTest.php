<?php

declare(strict_types=1);

namespace Flow\ETL\Tests\Unit\Runtime\Read;

use Flow\ETL\Foundation\Describe\Json;
use Flow\ETL\Foundation\VoidProgress;
use Flow\ETL\IO\Extractor\Criteria;
use Flow\ETL\IO\Extractor\File\FileSplit;
use Flow\ETL\Operators\Join\BroadcastJoin;
use Flow\ETL\Operators\Join\HashJoin;
use Flow\ETL\Operators\Transformer\RenameColumnTransformer;
use Flow\ETL\Planning\Physical\JoinStep;
use Flow\ETL\Planning\Physical\PipelineSteps;
use Flow\ETL\Runtime\Executor\RunCounts;
use Flow\ETL\Runtime\Launcher\Capacity;
use Flow\ETL\Runtime\Launcher\CutReason;
use Flow\ETL\Runtime\Launcher\LaunchCut;
use Flow\ETL\Runtime\Launcher\ProcessLauncher;
use Flow\ETL\Runtime\Read\ParallelRead;
use Flow\ETL\Runtime\Shuffle\ColumnsRouting;
use Flow\ETL\Runtime\Shuffle\HashRouting;
use Flow\ETL\Runtime\Shuffle\Shuffle;
use Flow\ETL\Runtime\Shuffle\ShuffleLaunch;
use Flow\ETL\Storage\Floe\FloeSerializer;
use Flow\ETL\Storage\MemoryRowsStorage;
use Flow\ETL\Storage\PsrRowsStorage;
use Flow\ETL\Storage\RowsStorage;
use Flow\ETL\Tests\Context\FloeFilesContext;
use Flow\ETL\Tests\Context\Launchers;
use Flow\ETL\Tests\Context\ReaderRoundTrip;
use Flow\ETL\Tests\Context\RowsStorageContext;
use Flow\ETL\Tests\Context\ScratchBuckets;
use Flow\ETL\Tests\Context\ShuffleScenarios;
use Flow\ETL\Tests\Double\ArrayCache;
use Flow\ETL\Tests\Double\FixedSplitsExtractor;
use Flow\ETL\Tests\Double\OutOfOrderLauncher;
use Flow\ETL\Tests\Double\ReaderSwappedExtractor;
use Flow\ETL\Tests\Double\RecordingProgress;
use Flow\ETL\Tests\Double\RecordingSplittableExtractor;
use Flow\ETL\Tests\Double\WorkerPeakLauncher;
use Flow\ETL\Tests\Mother\HashJoinMother;
use Flow\ETL\Tests\Mother\LaunchCutMother;
use Flow\ETL\Tests\Mother\PhysicalPlanMother;
use Flow\ETL\Values\Column\PhpBackend;
use Flow\ETL\Values\Join\JoinType;
use Flow\ETL\Values\Memory\Unit;
use LogicException;
use PHPUnit\Framework\TestCase;

use function array_fill;
use function array_keys;
use function array_map;
use function basename;
use function count;
use function Flow\ETL\DSL\array_to_rows;
use function Flow\ETL\DSL\config_builder;
use function Flow\ETL\DSL\flow_context;
use function Flow\ETL\DSL\from_rows;
use function Flow\ETL\DSL\int_schema;
use function Flow\ETL\DSL\join_on;
use function Flow\ETL\DSL\schema;
use function Flow\ETL\DSL\str_schema;
use function Flow\Filesystem\DSL\native_local_filesystem;
use function Flow\Filesystem\DSL\path;
use function Flow\Floe\DSL\from_floe;
use function Flow\Floe\DSL\to_floe;
use function Flow\Types\DSL\type_array;
use function Flow\Types\DSL\type_instance_of;
use function Flow\Types\DSL\type_string;
use function glob;
use function ksort;
use function min;
use function range;
use function str_repeat;

final class ParallelReadTest extends TestCase
{
    public ScratchBuckets $scratch;

    public static function join(JoinType $type): JoinStep
    {
        $right = PhysicalPlanMother::reading(from_rows(array_to_rows(
            [['id' => 1, 'r' => 'x']],
            schema(int_schema('id'), str_schema('r')),
        )));

        return new JoinStep(
            HashJoinMother::resident(join_on(['id' => 'id'], 'r_'), $type)->bind(
                schema(int_schema('id')),
                $right->schema(),
            )->step,
            $right,
        );
    }

    public static function stage(JoinType $type): ShuffleLaunch
    {
        $step = self::join($type);
        $join = type_instance_of(HashJoin::class)->assert($step->join);

        return new ShuffleLaunch(
            Shuffle::of($join->distribution() ?? throw new LogicException('A bound equality join distributes'), $join),
            new PipelineSteps([new RenameColumnTransformer('r_r', 'name')]),
            null,
            $step,
        );
    }

    public static function source(): FixedSplitsExtractor
    {
        return new FixedSplitsExtractor(
            from_floe(path('file:///in.floe'))->withSchema(schema(int_schema('id')))->reader(),
            [
                new FileSplit(path('file:///in.floe'), 0, 4),
                new FileSplit(path('file:///in.floe'), 4, 4),
            ],
        );
    }

    public static function cut(?ShuffleLaunch $stage): LaunchCut
    {
        return new LaunchCut(new PipelineSteps(), null, new PipelineSteps(), CutReason::end, true, $stage);
    }

    /**
     * @param int<1, max> $slots
     */
    public static function splitRead(int $slots, RowsStorage $storage): ParallelRead
    {
        return new ParallelRead(new OutOfOrderLauncher(new Capacity(slots: $slots, thresholdBytes: 1)), $storage);
    }

    protected function setUp(): void
    {
        $this->scratch = ScratchBuckets::create('split-read', 7);
    }

    protected function tearDown(): void
    {
        $this->scratch->remove();
    }

    public function test_one_slot_is_serial(): void
    {
        static::assertNull(
            self::splitRead(1, $this->scratch->storage)
                ->rows(self::source(), flow_context(), new Criteria(), self::cut(null), new VoidProgress()),
        );
    }

    public function test_a_describable_reader_and_storage_with_two_slots_split(): void
    {
        static::assertNotNull(
            self::splitRead(2, $this->scratch->storage)
                ->rows(self::source(), flow_context(), new Criteria(), self::cut(null), new VoidProgress()),
        );
    }

    public function test_the_launch_context_carries_the_reader_of_the_read_once_at_key_zero(): void
    {
        $root = ReaderRoundTrip::scratch('context-reader');
        FloeFilesContext::writeFiles(native_local_filesystem(), [
            $root->suffix('/a.floe')->uri() => array_to_rows([['id' => 1]], schema(int_schema('id'))),
            $root->suffix('/b.floe')->uri() => array_to_rows([['id' => 2]], schema(int_schema('id'))),
        ]);
        $source = from_floe([$root->suffix('/a.floe'), $root->suffix('/b.floe')]);
        $launcher = new OutOfOrderLauncher(new Capacity(slots: 2, thresholdBytes: 1));

        try {
            RowsStorageContext::rows(Launchers::launched(new ParallelRead($launcher, new MemoryRowsStorage())->rows(
                $source,
                flow_context(),
                new Criteria(),
                LaunchCutMother::readOnly($source),
                new VoidProgress(),
            )));

            $readers = type_array()->assert(
                type_array()->assert($launcher->exchanges[0]->context()->normalize()['data'])['readers'] ?? null,
            );

            static::assertSame([0], array_keys($readers));
            static::assertEquals(
                $source->reader()->describe()?->normalize(),
                $launcher->contexts[0]->reader(0)->describe()?->normalize(),
            );
        } finally {
            native_local_filesystem()->rm($root);
        }
    }

    public function test_a_join_launch_carries_the_reader_of_each_side_at_its_key(): void
    {
        $root = ReaderRoundTrip::scratch('join-readers');

        try {
            $launcher = new OutOfOrderLauncher(new Capacity(slots: 2, thresholdBytes: 1));
            RowsStorageContext::rows(ShuffleScenarios::hashedJoinRows($root, $launcher, $this->scratch->storage));
            $keys = [];

            foreach ($launcher->tasks[0] ?? [] as $task) {
                $input = type_array()->assert(
                    type_array()->assert(
                        type_array()->assert(
                            type_array()->assert(
                                type_array()->assert(Json::decode($task->envelope))['handler'],
                            )['data'],
                        )['input'],
                    )['data'],
                );
                $split = type_array()->assert(type_array()->assert($input['split'])['data']);

                static::assertStringNotContainsString('FileSplitReader', $task->envelope);
                $keys[basename(type_string()->assert(type_array()->assert($split['path'])['uri']))] = $input['reader'];
            }

            ksort($keys);

            static::assertSame(
                ['left-a.floe' => 0, 'left-b.floe' => 0, 'right-a.floe' => 1, 'right-b.floe' => 1],
                $keys,
            );
            static::assertSame(
                [0, 1],
                array_keys(type_array()->assert(
                    type_array()->assert($launcher->exchanges[0]->context()->normalize()['data'])['readers'] ?? null,
                )),
            );
        } finally {
            native_local_filesystem()->rm($root);
        }
    }

    public function test_the_bucket_wave_of_a_join_launch_carries_no_reader(): void
    {
        $root = ReaderRoundTrip::scratch('join-bucket-wave');

        try {
            $launcher = new OutOfOrderLauncher(new Capacity(slots: 2, thresholdBytes: 1));
            $rows = RowsStorageContext::rows(ShuffleScenarios::hashedJoinRows(
                $root,
                $launcher,
                $this->scratch->storage,
            ));

            static::assertCount(2, $launcher->contexts);
            static::assertCount(2, $launcher->contexts[0]->readers);
            static::assertSame([], $launcher->contexts[1]->readers);
            static::assertSame(
                [['id' => 1, 'r_id' => 1, 'r_r' => 'x'], ['id' => 2, 'r_id' => 2, 'r_r' => 'y']],
                ShuffleScenarios::sorted($rows),
            );
        } finally {
            native_local_filesystem()->rm($root);
        }
    }

    public function test_a_bucket_that_no_second_wave_task_reads_is_removed_when_the_rows_end(): void
    {
        $root = ReaderRoundTrip::scratch('join-no-bucket');

        try {
            RowsStorageContext::rows(ShuffleScenarios::hashedJoinRows(
                $root,
                new OutOfOrderLauncher(new Capacity(slots: 2, thresholdBytes: 1)),
                $this->scratch->storage,
                rightRows: 0,
            ));

            static::assertSame([], glob($this->scratch->root->path() . '/flow-php-rows/*') ?: []);
        } finally {
            native_local_filesystem()->rm($root);
        }
    }

    public function test_the_read_progress_is_busy_while_the_first_wave_works_and_done_after_it(): void
    {
        $root = ReaderRoundTrip::scratch('join-read-progress');
        $read = new RecordingProgress();

        try {
            RowsStorageContext::rows(ShuffleScenarios::hashedJoinRows(
                $root,
                new OutOfOrderLauncher(new Capacity(slots: 2, thresholdBytes: 1)),
                $this->scratch->storage,
                $read,
            ));

            static::assertSame([1, 1], [$read->busyCalls, $read->doneCalls]);
        } finally {
            native_local_filesystem()->rm($root);
        }
    }

    public function test_the_shuffle_progress_is_busy_while_the_second_wave_works_and_done_after_it(): void
    {
        $root = ReaderRoundTrip::scratch('join-shuffle-progress');
        $shuffle = new RecordingProgress();

        try {
            RowsStorageContext::rows(ShuffleScenarios::hashedJoinRows(
                $root,
                new OutOfOrderLauncher(new Capacity(slots: 2, thresholdBytes: 1)),
                $this->scratch->storage,
                shuffle: $shuffle,
            ));

            static::assertSame([1, 1], [$shuffle->busyCalls, $shuffle->doneCalls]);
        } finally {
            native_local_filesystem()->rm($root);
        }
    }

    public function test_each_wave_of_a_join_launch_works_with_as_many_workers_as_it_has_tasks(): void
    {
        $root = ReaderRoundTrip::scratch('join-concurrency');
        $launcher = new OutOfOrderLauncher(new Capacity(slots: 2, thresholdBytes: 1));

        try {
            RowsStorageContext::rows(ShuffleScenarios::hashedJoinRows($root, $launcher, $this->scratch->storage));

            static::assertSame(
                array_map(static fn(array $tasks): int => min(2, count($tasks)), $launcher->tasks),
                $launcher->concurrency,
            );
        } finally {
            native_local_filesystem()->rm($root);
        }
    }

    public function test_the_second_wave_reads_the_buckets_of_the_right_side_when_the_left_side_wrote_none(): void
    {
        $root = ReaderRoundTrip::scratch('join-right-side-wave');
        $launcher = new OutOfOrderLauncher(new Capacity(slots: 2, thresholdBytes: 1));

        try {
            RowsStorageContext::rows(ShuffleScenarios::hashedJoinRows(
                $root,
                $launcher,
                $this->scratch->storage,
                leftRows: 0,
            ));

            static::assertSame(2, $launcher->launches);
        } finally {
            native_local_filesystem()->rm($root);
        }
    }

    public function test_a_storage_that_does_not_describe_itself_is_serial(): void
    {
        static::assertNull(
            self::splitRead(2, new PsrRowsStorage(new ArrayCache(), new FloeSerializer(new PhpBackend())))
                ->rows(self::source(), flow_context(), new Criteria(), self::cut(null), new VoidProgress()),
        );
    }

    public function test_a_source_with_one_split_is_serial(): void
    {
        $source = new FixedSplitsExtractor(
            from_floe(path('file:///in.floe'))->withSchema(schema(int_schema('id')))->reader(),
            [new FileSplit(path('file:///in.floe'), 0, 4)],
        );

        static::assertNull(
            self::splitRead(2, $this->scratch->storage)
                ->rows($source, flow_context(), new Criteria(), self::cut(null), new VoidProgress()),
        );
    }

    public function test_a_read_without_a_shuffle_ships_over_any_describable_storage(): void
    {
        static::assertNotNull(
            self::splitRead(2, new MemoryRowsStorage())
                ->rows(self::source(), flow_context(), new Criteria(), self::cut(null), new VoidProgress()),
        );
    }

    public function test_a_shuffle_needs_filesystem_buckets(): void
    {
        $stage = new ShuffleLaunch(new Shuffle(HashRouting::left(['k'])), new PipelineSteps(), null);

        static::assertNull(
            self::splitRead(2, new MemoryRowsStorage())
                ->rows(self::source(), flow_context(), new Criteria(), self::cut($stage), new VoidProgress()),
        );
        static::assertNotNull(
            self::splitRead(2, $this->scratch->storage)
                ->rows(self::source(), flow_context(), new Criteria(), self::cut($stage), new VoidProgress()),
        );
    }

    public function test_a_small_repeatable_right_side_broadcasts_into_a_one_wave_stage(): void
    {
        $stage = self::stage(JoinType::left);

        $broadcast = self::splitRead(2, $this->scratch->storage)
            ->broadcast($stage, $this->scratch->storage, 'broadcast-r', flow_context(), new ColumnsRouting());

        static::assertNotNull($broadcast?->shuffle);
        static::assertInstanceOf(ColumnsRouting::class, $broadcast->shuffle->routing);
        static::assertSame(
            [BroadcastJoin::class],
            array_map(static fn(object $step): string => $step::class, $broadcast->shuffle->map),
        );
        static::assertSame([], $broadcast->shuffle->reduce);
        static::assertSame($stage->steps, $broadcast->steps);
        static::assertNull($broadcast->join);
        static::assertSame(
            [['id' => 1, 'r' => 'x']],
            RowsStorageContext::rows($this->scratch->storage->get('broadcast-r')),
        );
    }

    public function test_a_fallback_after_an_abandoned_broadcast_keeps_the_peaks_of_its_workers_and_none_of_its_rows(): void
    {
        $rows = array_to_rows(
            array_map(static fn(int $id): array => ['id' => $id, 'r' => str_repeat('x', 1000)], range(1, 1000)),
            schema(int_schema('id'), str_schema('r')),
        );
        $right = PhysicalPlanMother::reading(new FixedSplitsExtractor(
            new RecordingSplittableExtractor($rows->schema(), array_fill(0, 50, $rows))->reader(),
            [new FileSplit(path('memory://right'), 0, null)],
        ));
        $join = HashJoinMother::with(
            join_on(['id' => 'id'], 'r_'),
            JoinType::inner,
            new MemoryRowsStorage(),
            broadcastLimit: Unit::fromBytes(1),
        )->bind(schema(int_schema('id')), $rows->schema())->step;
        $stage = new ShuffleLaunch(
            Shuffle::of($join->distribution() ?? throw new LogicException('A bound equality join distributes'), $join),
            new PipelineSteps(),
            null,
            new JoinStep($join, $right),
        );
        $counts = new RunCounts();

        // the context's launcher is not a ProcessLauncher, so the right side cannot ship once the broadcast gave up
        static::assertNull(
            self::splitRead(2, $this->scratch->storage)
                ->rows(
                    self::source(),
                    flow_context(config_builder()->launcher(new WorkerPeakLauncher(101, 40_000_000))->build()),
                    new Criteria(),
                    self::cut($stage),
                    new VoidProgress(),
                    $counts,
                ),
        );
        static::assertSame([], $counts->statistics());
        static::assertEquals([Unit::fromBytes(40_000_000)], $counts->processes(Unit::fromMb(10))->workers);
    }

    public function test_a_right_join_never_broadcasts(): void
    {
        static::assertNull(
            self::splitRead(2, $this->scratch->storage)
                ->broadcast(
                    self::stage(JoinType::right),
                    $this->scratch->storage,
                    'broadcast-r',
                    flow_context(),
                    new ColumnsRouting(),
                ),
        );
    }

    public function test_a_right_side_that_is_not_a_parallel_read_does_not_ship(): void
    {
        static::assertNull(
            self::splitRead(2, $this->scratch->storage)->rightSide(self::stage(JoinType::left), flow_context()),
        );
    }

    public function test_a_join_that_does_not_hash_has_no_right_side_to_ship(): void
    {
        static::assertNull(
            self::splitRead(2, $this->scratch->storage)
                ->rightSide(
                    new ShuffleLaunch(null, new PipelineSteps(), null, self::join(JoinType::left)),
                    flow_context(),
                ),
        );
    }

    public function test_a_parallel_read_on_the_right_ships_as_a_side_read_under_the_process_launcher(): void
    {
        $right = PhysicalPlanMother::reading(
            from_floe(path('file:///right.floe'))->withSchema(schema(int_schema('id'), str_schema('r'))),
        );
        $join = HashJoinMother::resident(join_on(['id' => 'id'], 'r_'), JoinType::left)->bind(
            schema(int_schema('id')),
            $right->schema(),
        )->step;
        $stage = new ShuffleLaunch(
            Shuffle::of($join->distribution() ?? throw new LogicException('A bound equality join distributes'), $join),
            new PipelineSteps(),
            null,
            new JoinStep($join, $right),
        );

        $launcher = new OutOfOrderLauncher(new Capacity(slots: 2, thresholdBytes: 1));

        static::assertNotNull(new ParallelRead($launcher, $this->scratch->storage)->rightSide(
            $stage,
            flow_context(config_builder()->launcher($launcher)->build()),
        ));
    }

    public function test_a_parallel_read_on_the_right_does_not_ship_when_another_launcher_than_the_configured_one_runs_the_read(): void
    {
        $right = PhysicalPlanMother::reading(
            from_floe(path('file:///right.floe'))->withSchema(schema(int_schema('id'), str_schema('r'))),
        );
        $join = HashJoinMother::resident(join_on(['id' => 'id'], 'r_'), JoinType::left)->bind(
            schema(int_schema('id')),
            $right->schema(),
        )->step;
        $stage = new ShuffleLaunch(
            Shuffle::of($join->distribution() ?? throw new LogicException('A bound equality join distributes'), $join),
            new PipelineSteps(),
            null,
            new JoinStep($join, $right),
        );

        static::assertNull(
            self::splitRead(2, $this->scratch->storage)
                ->rightSide(
                    $stage,
                    flow_context(config_builder()->launcher(new ProcessLauncher(new Capacity(slots: 2)))->build()),
                ),
        );
    }

    public function test_a_join_that_does_not_hash_ships_no_right_side_under_the_process_launcher(): void
    {
        $right = PhysicalPlanMother::reading(
            from_floe(path('file:///right.floe'))->withSchema(schema(int_schema('id'), str_schema('r'))),
        );
        $join = HashJoinMother::resident(join_on(['id' => 'id'], 'r_'), JoinType::left)->bind(
            schema(int_schema('id')),
            $right->schema(),
        )->step;

        $launcher = new OutOfOrderLauncher(new Capacity(slots: 2, thresholdBytes: 1));

        static::assertNull(new ParallelRead($launcher, $this->scratch->storage)->rightSide(
            new ShuffleLaunch(null, new PipelineSteps(), null, new JoinStep($join, $right)),
            flow_context(config_builder()->launcher($launcher)->build()),
        ));
    }

    public function test_a_right_side_with_a_reject_loader_does_not_ship(): void
    {
        $floe = from_floe(path('file:///right.floe'))->withSchema(schema(int_schema('id'), str_schema('r')));
        $right = PhysicalPlanMother::reading(
            new ReaderSwappedExtractor(
                $floe,
                $floe->reader()->withCorruptedRecords(to_floe(path('file:///rejects/{part}.floe'))),
            ),
        );
        $join = HashJoinMother::resident(join_on(['id' => 'id'], 'r_'), JoinType::left)->bind(
            schema(int_schema('id')),
            $right->schema(),
        )->step;

        $launcher = new OutOfOrderLauncher(new Capacity(slots: 2, thresholdBytes: 1));

        static::assertNull(new ParallelRead($launcher, $this->scratch->storage)->rightSide(
            new ShuffleLaunch(
                Shuffle::of(
                    $join->distribution() ?? throw new LogicException('A bound equality join distributes'),
                    $join,
                ),
                new PipelineSteps(),
                null,
                new JoinStep($join, $right),
            ),
            flow_context(config_builder()->launcher($launcher)->build()),
        ));
    }

    public function test_bytes_add_up_every_split_and_no_split_is_zero_bytes(): void
    {
        static::assertSame(0, ParallelRead::bytes([]));
        static::assertSame(10, ParallelRead::bytes([new FileSplit(path('file:///a.floe'), 0, 10)]));
        static::assertSame(30, ParallelRead::bytes([
            new FileSplit(path('file:///a.floe'), 0, 10),
            new FileSplit(path('file:///a.floe'), 10, 20),
        ]));
    }
}
