<?php

declare(strict_types=1);

namespace Flow\ETL\Tests\Integration\Runtime\Read;

use DomainException;
use Flow\ETL\API\DataFrame;
use Flow\ETL\Foundation\StageName;
use Flow\ETL\Foundation\StageProgress;
use Flow\ETL\Functions\Join\Condition\Any;
use Flow\ETL\Functions\Join\Condition\Equal;
use Flow\ETL\Functions\Join\Expression;
use Flow\ETL\Operators\Join\HashJoin;
use Flow\ETL\Planning\Physical\JoinStep;
use Flow\ETL\Runtime\Launcher\CutReason;
use Flow\ETL\Runtime\Launcher\Launcher;
use Flow\ETL\Runtime\Launcher\ProcessLauncher;
use Flow\ETL\Runtime\Metrics\SourceStatistics;
use Flow\ETL\Runtime\Shuffle\HashRouting;
use Flow\ETL\Runtime\Shuffle\ShuffleLaunch;
use Flow\ETL\Tests\Context\FloeFilesContext;
use Flow\ETL\Tests\Context\Launchers;
use Flow\ETL\Tests\Context\MemoryTelemetryContext;
use Flow\ETL\Tests\Context\StageEntries;
use Flow\ETL\Tests\Context\WrittenFiles;
use Flow\ETL\Tests\Double\CountingExtractor;
use Flow\ETL\Tests\Double\NonRepeatableExtractor;
use Flow\ETL\Tests\Double\RecordingHeartbeat;
use Flow\ETL\Tests\Double\RecordingLauncher;
use Flow\ETL\Tests\Double\SpyLoader;
use Flow\ETL\Tests\Double\SteppingClock;
use Flow\ETL\Tests\Double\ThrowingTransformer;
use Flow\ETL\Tests\FlowIntegrationTestCase;
use Flow\ETL\Values\Join\JoinType;
use Flow\ETL\Values\Memory\Unit;
use Flow\ETL\Values\Rows;
use Flow\ETL\Values\Schema;
use LogicException;
use PHPUnit\Framework\Attributes\TestWith;

use function array_chunk;
use function array_map;
use function count;
use function filesize;
use function Flow\ETL\DSL\analyze;
use function Flow\ETL\DSL\array_to_rows;
use function Flow\ETL\DSL\capacity;
use function Flow\ETL\DSL\config_builder;
use function Flow\ETL\DSL\data_frame;
use function Flow\ETL\DSL\from_rows;
use function Flow\ETL\DSL\hash_join;
use function Flow\ETL\DSL\int_schema;
use function Flow\ETL\DSL\join_on;
use function Flow\ETL\DSL\lit;
use function Flow\ETL\DSL\process_launcher;
use function Flow\ETL\DSL\ref;
use function Flow\ETL\DSL\schema;
use function Flow\ETL\DSL\skip_rows_handler;
use function Flow\ETL\DSL\str_schema;
use function Flow\ETL\DSL\telemetry_options;
use function Flow\Filesystem\DSL\native_local_filesystem;
use function Flow\Floe\DSL\from_floe;
use function Flow\Floe\DSL\to_floe;
use function Flow\Types\DSL\type_instance_of;
use function glob;
use function intdiv;
use function max;
use function range;
use function sprintf;
use function str_repeat;
use function str_replace;
use function usort;
use function var_export;

use const PHP_INT_MAX;

final class ShuffleJoinTest extends FlowIntegrationTestCase
{
    public function test_a_write_after_a_broadcast_join_writes_parts_from_wave_one(): void
    {
        $this
            ->frame($this->launcher())
            ->join(data_frame()->read($this->right()), join_on(['k' => 'code'], 'r_'), JoinType::inner)
            ->write(to_floe($this->cacheDir->suffix('/out/part-{part}.floe')))
            ->run();

        static::assertGreaterThan(1, count(glob($this->cacheDir->path() . '/out/part-*.floe') ?: []));
        static::assertSame(
            var_export(
                self::sorted(
                    $this
                        ->frame(null)
                        ->join(data_frame()->read($this->right()), join_on(['k' => 'code'], 'r_'), JoinType::inner)
                        ->fetch(),
                ),
                true,
            ),
            var_export(
                self::sorted(data_frame()->read(from_floe($this->cacheDir->suffix('/out/*.floe')))->fetch()),
                true,
            ),
        );
        static::assertSame([], WrittenFiles::temporaryOutputs($this->cacheDir));
        $this->assertRanInWorkers();
        $this->assertNoLeftover();
    }

    public int $fileBytes = 0;

    protected function setUp(): void
    {
        parent::setUp();

        foreach (['a', 'b', 'c'] as $file => $name) {
            $rows = [];

            foreach (range(1, 1000) as $row) {
                $id = ($file * 1000) + $row;
                $rows[] = [
                    'id' => $id,
                    'k' => ($id % 13) === 0 ? null : 'k' . ($id % 50),
                    'v' => $id % 7,
                    's' => 's' . ($id % 3),
                ];
            }

            $uri = $this->cacheDir->path() . "/src/{$name}.floe";
            FloeFilesContext::writeSectioned(
                native_local_filesystem(),
                $uri,
                ...array_map(
                    static fn(array $section): Rows => array_to_rows($section, self::schema()),
                    array_chunk($rows, 500),
                ),
            );
            $this->fileBytes = (int) filesize($uri);
        }
    }

    public static function schema(): Schema
    {
        return schema(int_schema('id'), str_schema('k', true), int_schema('v'), str_schema('s'));
    }

    /**
     * @return array<int, array<array-key, mixed>>
     */
    public static function sorted(Rows $rows): array
    {
        $all = $rows->toArray();
        usort($all, static fn(array $a, array $b): int => var_export($a, true) <=> var_export($b, true));

        return $all;
    }

    public function frame(?Launcher $launcher): DataFrame
    {
        return data_frame($launcher === null ? config_builder() : config_builder()->launcher($launcher))
            ->read(from_floe($this->cacheDir->suffix('/src/*.floe')));
    }

    public function launcher(): ProcessLauncher
    {
        return process_launcher(
            capacity(slots: 2, split_bytes: max(1, intdiv($this->fileBytes, 2)), threshold_bytes: 1),
            exchange_root: $this->cacheDir,
        );
    }

    public function assertRanInWorkers(): void
    {
        static::assertDirectoryExists($this->cacheDir->path() . '/flow-php-launch');
    }

    public function assertNoLeftover(): void
    {
        static::assertSame([], Launchers::runDirectories($this->cacheDir->path()));
        static::assertSame([], glob($this->cacheDir->path() . '/flow-php-launch/flow-php-rows/*') ?: []);
    }

    public static function countries(): Rows
    {
        $rows = [['code' => null, 'name' => 'none']];

        foreach (range(0, 39) as $i) {
            $rows[] = ['code' => 'k' . $i, 'name' => 'name' . $i];
        }

        return array_to_rows($rows, schema(str_schema('code', true), str_schema('name')));
    }

    public function right(): CountingExtractor
    {
        return new CountingExtractor(self::countries()->schema(), self::countries());
    }

    #[TestWith([JoinType::inner])]
    #[TestWith([JoinType::left])]
    #[TestWith([JoinType::left_anti])]
    public function test_a_broadcast_join_equals_the_serial_rows_in_order(JoinType $type): void
    {
        $right = $this->right();
        $joined = fn(DataFrame $frame, CountingExtractor $right): DataFrame => $frame->join(
            data_frame()->read($right),
            join_on(['k' => 'code'], 'r_'),
            $type,
        );
        $launcher = new RecordingLauncher($this->launcher());
        $parallel = $joined($this->frame($launcher), $right);

        static::assertSame(
            var_export($joined($this->frame(null), $this->right())->fetch()->toArray(), true),
            var_export($parallel->fetch()->toArray(), true),
        );
        static::assertInstanceOf(
            HashRouting::class,
            type_instance_of(ShuffleLaunch::class)->assert(Launchers::cut($launcher, 0)->stage)->shuffle?->routing,
        );
        static::assertSame(1, $right->extractCalls);
        $this->assertRanInWorkers();
        $this->assertNoLeftover();
    }

    #[TestWith([JoinType::inner])]
    #[TestWith([JoinType::left])]
    #[TestWith([JoinType::right])]
    #[TestWith([JoinType::left_anti])]
    public function test_a_hashed_join_equals_the_serial_rows_as_a_set(JoinType $type): void
    {
        static::assertSame(
            var_export(
                self::sorted(
                    (fn(DataFrame $frame): DataFrame => $frame->join(
                        data_frame()
                            ->read(from_floe($this->cacheDir->suffix('/src/b.floe')))
                            ->rename('k', 'code')
                            ->rename('id', 'rid')
                            ->drop('v', 's')
                            ->filter(ref('rid')->mod(lit(20))->equals(lit(0))),
                        join_on(['k' => 'code'], 'r_'),
                        $type,
                    ))($this->frame(null))->fetch(),
                ),
                true,
            ),
            var_export(
                self::sorted(
                    data_frame(
                        config_builder()
                            ->join(hash_join()->broadcastLimit(Unit::fromBytes(1)))
                            ->launcher($this->launcher())
                            ->build(),
                    )
                        ->read(from_floe($this->cacheDir->suffix('/src/*.floe')))
                        ->join(
                            data_frame()
                                ->read(from_floe($this->cacheDir->suffix('/src/b.floe')))
                                ->rename('k', 'code')
                                ->rename('id', 'rid')
                                ->drop('v', 's')
                                ->filter(ref('rid')->mod(lit(20))->equals(lit(0))),
                            join_on(['k' => 'code'], 'r_'),
                            $type,
                        )
                        ->fetch(),
                ),
                true,
            ),
        );
        $this->assertRanInWorkers();
        $this->assertNoLeftover();
    }

    public function test_a_per_operation_broadcast_limit_is_honoured(): void
    {
        $joined = fn(DataFrame $frame): DataFrame => $frame->join(
            data_frame()
                ->read(from_floe($this->cacheDir->suffix('/src/b.floe')))
                ->rename('k', 'code')
                ->rename('id', 'rid')
                ->drop('v', 's')
                ->filter(ref('rid')->mod(lit(20))->equals(lit(0))),
            join_on(['k' => 'code'], 'r_'),
            JoinType::inner,
            hash_join()->broadcastLimit(Unit::fromBytes(1)),
        );

        static::assertSame(
            var_export(self::sorted($joined($this->frame(null))->fetch()), true),
            var_export(self::sorted($joined($this->frame($this->launcher()))->fetch()), true),
        );
        $this->assertRanInWorkers();
        $this->assertNoLeftover();
    }

    public function test_a_right_side_over_its_broadcast_limit_in_memory_is_shuffled_although_each_batch_fits(): void
    {
        data_frame()
            ->read(from_rows(...array_map(
                static fn(int $from): Rows => array_to_rows(
                    array_map(
                        static fn(int $code): array => ['code' => $code, 'note' => str_repeat('n', 200)],
                        range($from, $from + 1_999),
                    ),
                    schema(int_schema('code'), str_schema('note')),
                ),
                range(1, 40_000, 2_000),
            )))
            ->write(to_floe($this->cacheDir->path() . '/big/right.floe'))
            ->run();
        $joined = fn(DataFrame $frame): DataFrame => $frame->join(
            data_frame()->read(from_floe($this->cacheDir->path() . '/big/right.floe')),
            join_on(['id' => 'code'], 'r_'),
            JoinType::inner,
            hash_join()->broadcastLimit(Unit::fromMb(4)),
        );
        $recording = new RecordingHeartbeat();

        static::assertSame(
            var_export(self::sorted($joined($this->frame(null))->fetch()), true),
            var_export(
                self::sorted(
                    $joined(
                        data_frame(
                            config_builder()
                                ->launcher($this->launcher())
                                ->clock(new SteppingClock())
                                ->heartbeat($recording, everySeconds: 1)
                                ->build(),
                        )
                            ->read(from_floe($this->cacheDir->suffix('/src/*.floe'))),
                    )->fetch(),
                ),
                true,
            ),
        );
        // a shuffled join counts every right row it hashes, a broadcast join only the rows it emits
        static::assertSame(
            [40_000],
            array_map(
                static fn(StageProgress $stage): int => $stage->count,
                StageEntries::named([
                    $recording->pulses()[count($recording->pulses()) - 1] ?? throw new LogicException('the run beat'),
                ], StageName::join)[0] ?? [],
            ),
        );
        $this->assertRanInWorkers();
        $this->assertNoLeftover();
    }

    public function test_a_non_repeatable_right_side_is_never_broadcast(): void
    {
        $right = new CountingExtractor(self::countries()->schema(), self::countries());
        static::assertSame(
            var_export(
                $this
                    ->frame(null)
                    ->join(
                        data_frame()->read(new NonRepeatableExtractor($this->right())),
                        join_on(['k' => 'code'], 'r_'),
                        JoinType::inner,
                    )
                    ->fetch()
                    ->toArray(),
                true,
            ),
            var_export(
                $this
                    ->frame($this->launcher())
                    ->join(
                        data_frame()->read(new NonRepeatableExtractor($right)),
                        join_on(['k' => 'code'], 'r_'),
                        JoinType::inner,
                    )
                    ->fetch()
                    ->toArray(),
                true,
            ),
        );
        static::assertSame(1, $right->extractCalls);
        $this->assertNoLeftover();
    }

    public function test_a_right_plan_with_a_loader_is_never_broadcast(): void
    {
        $spy = new SpyLoader();
        $right = $this->right();
        static::assertSame(
            var_export(
                $this
                    ->frame(null)
                    ->join(data_frame()->read($this->right()), join_on(['k' => 'code'], 'r_'), JoinType::inner)
                    ->fetch()
                    ->toArray(),
                true,
            ),
            var_export(
                $this
                    ->frame($this->launcher())
                    ->join(data_frame()->read($right)->write($spy), join_on(['k' => 'code'], 'r_'), JoinType::inner)
                    ->fetch()
                    ->toArray(),
                true,
            ),
        );
        static::assertSame(1, $right->extractCalls);
        static::assertCount(41, $spy->loadedRowsToArray());
        $this->assertNoLeftover();
    }

    public function test_a_non_equality_right_join_runs_in_the_parent(): void
    {
        $joined = fn(DataFrame $frame): DataFrame => $frame->join(
            data_frame()->read($this->right()),
            Expression::on(new Any(new Equal('k', 'code'), new Equal('s', 'name')), 'r_'),
            JoinType::right,
        );
        $launcher = new RecordingLauncher($this->launcher());
        $parallel = $joined($this->frame($launcher));

        static::assertSame(
            var_export(self::sorted($joined($this->frame(null))->fetch()), true),
            var_export(self::sorted($parallel->fetch()), true),
        );
        static::assertSame(CutReason::processor, Launchers::cut($launcher, 0)->end);
        static::assertInstanceOf(
            HashJoin::class,
            type_instance_of(JoinStep::class)->assert(Launchers::cut($launcher, 0)->from())->join,
        );
        $this->assertNoLeftover();
    }

    public function test_a_join_whose_right_side_does_not_ship_and_does_not_fit_runs_in_the_parent(): void
    {
        $joined = fn(DataFrame $frame): DataFrame => $frame->join(
            data_frame()->read($this->right()),
            join_on(['k' => 'code'], 'r_'),
            JoinType::inner,
            hash_join()->broadcastLimit(Unit::fromBytes(1)),
        );

        static::assertSame(
            var_export($joined($this->frame(null))->fetch()->toArray(), true),
            var_export($joined($this->frame($this->launcher()))->fetch()->toArray(), true),
        );
        $this->assertNoLeftover();
    }

    public function test_a_right_side_over_the_broadcast_limit_is_counted_once_as_serially(): void
    {
        $statistics = fn(?Launcher $launcher, DataFrame $right): array => array_map(
            static fn(SourceStatistics $source): string => sprintf(
                '%s %d %s',
                $source->extractor,
                $source->rows,
                $source->complete ? 'complete' : 'partial',
            ),
            $this
                ->frame($launcher)
                ->join(
                    $right,
                    join_on(['k' => 'code'], 'r_'),
                    JoinType::inner,
                    hash_join()->broadcastLimit(Unit::fromBytes(1)),
                )
                ->run(analyze()->withSourceStatistics())
                ->sources() ?? [],
        );
        $hashed = fn(): DataFrame => data_frame()
            ->read(from_floe($this->cacheDir->suffix('/src/b.floe')))
            ->rename('k', 'code')
            ->rename('id', 'rid')
            ->drop('v', 's')
            ->filter(ref('rid')->mod(lit(20))->equals(lit(0)));
        $parent = fn(): DataFrame => data_frame()->read($this->right());

        // a right side that does not ship: the parent runs it after the broadcast gave up
        static::assertEqualsCanonicalizing($statistics(null, $parent()), $statistics($this->launcher(), $parent()));
        static::assertEqualsCanonicalizing($statistics(null, $hashed()), $statistics($this->launcher(), $hashed()));
        $this->assertRanInWorkers();
    }

    public function test_a_failing_broadcast_right_side_fails_the_run_as_serially(): void
    {
        $failed = function (?Launcher $launcher): array {
            $telemetry = new MemoryTelemetryContext(telemetry_options(trace_loading: true, collect_metrics: true));
            $config = config_builder()->withTelemetry($telemetry->telemetry, $telemetry->options);

            try {
                data_frame($launcher === null ? $config : $config->launcher($launcher))
                    ->read(from_floe($this->cacheDir->suffix('/src/*.floe')))
                    ->join(
                        data_frame()
                            ->read($this->right())
                            ->with(new ThrowingTransformer(new DomainException('right side'))),
                        join_on(['k' => 'code'], 'r_'),
                        JoinType::inner,
                    )
                    ->run();
                static::fail('expected the right side to fail the run');
            } catch (DomainException $failure) {
                static::assertSame('right side', $failure->getMessage());
            }

            return $telemetry->signals();
        };
        $launcher = new RecordingLauncher($this->launcher());

        static::assertSame($failed(null), $failed($launcher));
        static::assertNotNull(type_instance_of(ShuffleLaunch::class)->assert(Launchers::cut(
            $launcher,
            0,
        )->stage)->join);
        $this->assertNoLeftover();
    }

    public function test_a_skipped_broadcast_right_side_batch_joins_as_serially(): void
    {
        $joined = fn(?Launcher $launcher): array => $this
            ->frame($launcher)
            ->onError(skip_rows_handler())
            ->join(
                data_frame()->read($this->right())->with(new ThrowingTransformer(new DomainException('right side'))),
                join_on(['k' => 'code'], 'r_'),
                JoinType::left,
            )
            ->fetch()
            ->toArray();
        $launcher = new RecordingLauncher($this->launcher());

        static::assertSame(var_export($joined(null), true), var_export($joined($launcher), true));
        static::assertNotNull(type_instance_of(ShuffleLaunch::class)->assert(Launchers::cut(
            $launcher,
            0,
        )->stage)->join);
        $this->assertNoLeftover();
    }

    public function test_a_broadcast_that_one_worker_would_run_counts_the_right_side_once(): void
    {
        $oneWorker = new RecordingLauncher(process_launcher(
            capacity(slots: 2, split_bytes: max(1, intdiv($this->fileBytes, 2)), threshold_bytes: PHP_INT_MAX),
            exchange_root: $this->cacheDir,
        ));

        static::assertEqualsCanonicalizing(
            [3000, 41],
            array_map(
                static fn(SourceStatistics $source): int => $source->rows,
                $this
                    ->frame($oneWorker)
                    ->join(data_frame()->read($this->right()), join_on(['k' => 'code'], 'r_'), JoinType::inner)
                    ->run(analyze()->withSourceStatistics())
                    ->sources() ?? [],
            ),
        );
        static::assertNotNull(type_instance_of(ShuffleLaunch::class)->assert(Launchers::cut(
            $oneWorker,
            0,
        )->stage)->join);
        $this->assertNoLeftover();
    }

    public function test_a_broadcast_whose_tasks_do_not_encode_joins_as_serially_and_leaves_no_bucket(): void
    {
        $joined = fn(?Launcher $launcher): array => $this
            ->frame($launcher)
            ->filter(ref('s')->notEquals(lit("\xB1")))
            ->join(data_frame()->read($this->right()), join_on(['k' => 'code'], 'r_'), JoinType::inner)
            ->fetch()
            ->toArray();
        $launcher = new RecordingLauncher($this->launcher());

        static::assertSame(var_export($joined(null), true), var_export($joined($launcher), true));
        static::assertNotNull(type_instance_of(ShuffleLaunch::class)->assert(Launchers::cut(
            $launcher,
            0,
        )->stage)->join);
        $this->assertNoLeftover();
    }

    public function test_an_analyzed_join_counts_both_sources_serially_and_in_workers(): void
    {
        $counted = fn(?Launcher $launcher, ?Expression $on, bool $repeatable = true): array => array_map(
            static fn(SourceStatistics $source): int => $source->rows,
            $this
                ->frame($launcher)
                ->join(
                    data_frame()->read($repeatable ? $this->right() : new NonRepeatableExtractor($this->right())),
                    $on ?? join_on(['k' => 'code'], 'r_'),
                    JoinType::inner,
                )
                ->run(analyze()->withSourceStatistics())
                ->sources() ?? [],
        );

        static::assertEqualsCanonicalizing([3000, 41], $counted(launcher: null, on: null));
        static::assertEqualsCanonicalizing([3000, 41], $counted(launcher: $this->launcher(), on: null));
        static::assertEqualsCanonicalizing(
            [3000, 41],
            $counted(launcher: $this->launcher(), on: Expression::on(
                new Any(new Equal('k', 'code'), new Equal('s', 'name')),
                'r_',
            )),
        );
        // a right side that cannot run twice: the launch falls back to one process
        static::assertEqualsCanonicalizing(
            [3000, 41],
            $counted(launcher: $this->launcher(), on: null, repeatable: false),
        );
    }

    public function test_a_shuffled_join_shows_one_read_entry_for_each_side_with_its_location(): void
    {
        $recording = new RecordingHeartbeat();
        $left = $this->cacheDir->suffix('/src/*.floe');
        $right = $this->cacheDir->suffix('/src/b.floe');

        data_frame(
            config_builder()
                ->launcher($this->launcher())
                ->clock(new SteppingClock())
                ->heartbeat($recording, everySeconds: 1)
                ->build(),
        )
            ->read(from_floe($left))
            ->join(
                data_frame()->read(from_floe($right))->rename('k', 'code')->rename('id', 'rid')->drop('v', 's'),
                join_on(['k' => 'code'], 'r_'),
                JoinType::inner,
                hash_join()->broadcastLimit(Unit::fromBytes(1)),
            )
            ->run();

        $last = $recording->pulses()[count($recording->pulses()) - 1] ?? throw new LogicException('the run beat');
        $reads = StageEntries::named([$last], StageName::read)[0] ?? [];

        $this->assertRanInWorkers();
        static::assertEqualsCanonicalizing(
            [$left->location(), $right->location()],
            array_map(static fn(StageProgress $stage): ?string => $stage->subject, $reads),
        );
        static::assertNotContains(null, array_map(static fn(StageProgress $stage): ?int => $stage->id, $reads));
        static::assertEqualsCanonicalizing(
            [3000, 1000],
            array_map(static fn(StageProgress $stage): int => $stage->count, $reads),
        );
    }

    public function test_a_shuffled_join_entry_is_ended_in_the_last_pulse_of_a_completed_run(): void
    {
        $recording = new RecordingHeartbeat();

        data_frame(
            config_builder()
                ->launcher($this->launcher())
                ->clock(new SteppingClock())
                ->heartbeat($recording, everySeconds: 1)
                ->build(),
        )
            ->read(from_floe($this->cacheDir->suffix('/src/*.floe')))
            ->join(
                data_frame()
                    ->read(from_floe($this->cacheDir->suffix('/src/b.floe')))
                    ->rename('k', 'code')
                    ->rename('id', 'rid')
                    ->drop('v', 's'),
                join_on(['k' => 'code'], 'r_'),
                JoinType::inner,
                hash_join()->broadcastLimit(Unit::fromBytes(1)),
            )
            ->run();

        $last = $recording->pulses()[count($recording->pulses()) - 1] ?? throw new LogicException('the run beat');
        $joins = StageEntries::named([$last], StageName::join)[0] ?? [];

        $this->assertRanInWorkers();
        static::assertCount(1, $joins);
        static::assertSame('inner on k = code', $joins[0]->subject);
        static::assertNotNull($joins[0]->endedAtSeconds);
    }

    #[TestWith([false])]
    #[TestWith([true])]
    public function test_a_write_after_a_shuffled_join_commits_where_a_serial_run_commits(
        bool $sortedAndWrittenAgain,
    ): void {
        $orders = ['serial' => [], 'parallel' => []];

        foreach (['serial' => null, 'parallel' => $this->launcher()] as $mode => $launcher) {
            $recording = new RecordingHeartbeat();
            $config = config_builder()->clock(new SteppingClock())->heartbeat($recording, everySeconds: 1);
            $frame = data_frame(($launcher === null ? $config : $config->launcher($launcher))->build())
                ->read(from_floe($this->cacheDir->suffix('/src/*.floe')))
                ->join(
                    data_frame()
                        ->read(from_floe($this->cacheDir->suffix('/src/b.floe')))
                        ->rename('k', 'code')
                        ->rename('id', 'rid')
                        ->drop('v', 's'),
                    join_on(['k' => 'code'], 'r_'),
                    JoinType::inner,
                    hash_join()->broadcastLimit(Unit::fromBytes(1)),
                )
                ->write(to_floe($this->cacheDir->suffix("/out/{$mode}/a/part.floe")));

            if ($sortedAndWrittenAgain) {
                $frame = $frame->sortBy(ref('id'))->write(to_floe($this->cacheDir->suffix("/out/{$mode}/b/part.floe")));
            }

            $frame->run();
            $last = $recording->pulses()[count($recording->pulses()) - 1] ?? throw new LogicException('the run beat');
            $orders[$mode] = array_map(
                static fn(StageProgress $stage): string => (
                    $stage->name->value . ' ' . str_replace("/out/{$mode}/", '/out/', (string) $stage->subject)
                ),
                $last->stages,
            );
        }

        $this->assertRanInWorkers();
        static::assertSame($orders['serial'], $orders['parallel']);
    }
}
