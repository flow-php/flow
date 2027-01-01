<?php

declare(strict_types=1);

namespace Flow\ETL\Tests\Integration\Runtime\Read;

use Closure;
use Flow\ETL\API\DataFrame;
use Flow\ETL\Foundation\Exception\RemoteStepException;
use Flow\ETL\IO\Filesystem\SaveMode;
use Flow\ETL\Operators\Processor\GroupByAggregationProcessor;
use Flow\ETL\Runtime\ErrorHandler\IgnoreError;
use Flow\ETL\Runtime\Launcher\CutReason;
use Flow\ETL\Runtime\Launcher\Launcher;
use Flow\ETL\Runtime\Launcher\ProcessLauncher;
use Flow\ETL\Runtime\Metrics\PartitionHash;
use Flow\ETL\Runtime\Metrics\Report;
use Flow\ETL\Runtime\Shuffle\HashRouting;
use Flow\ETL\Runtime\Shuffle\ShuffleLaunch;
use Flow\ETL\Tests\Context\FloeFilesContext;
use Flow\ETL\Tests\Context\Launchers;
use Flow\ETL\Tests\Context\MemoryTelemetryContext;
use Flow\ETL\Tests\Context\SortedDatasetHash;
use Flow\ETL\Tests\Context\SortedRows;
use Flow\ETL\Tests\Context\WrittenFiles;
use Flow\ETL\Tests\Double\FailingReader;
use Flow\ETL\Tests\Double\ReaderSwappedExtractor;
use Flow\ETL\Tests\Double\RecordingLauncher;
use Flow\ETL\Tests\Double\ThrowingOnIdTransformer;
use Flow\ETL\Tests\FlowIntegrationTestCase;
use Flow\ETL\Values\Memory\Unit;
use Flow\ETL\Values\Rows;
use Flow\ETL\Values\Schema;
use Flow\Telemetry\Logger\Severity;
use Generator;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\Attributes\TestWith;

use function array_chunk;
use function array_column;
use function array_map;
use function array_sum;
use function count;
use function file_put_contents;
use function filesize;
use function Flow\ETL\DSL\add_row_index;
use function Flow\ETL\DSL\analyze;
use function Flow\ETL\DSL\array_to_rows;
use function Flow\ETL\DSL\average;
use function Flow\ETL\DSL\capacity;
use function Flow\ETL\DSL\collect;
use function Flow\ETL\DSL\collect_unique;
use function Flow\ETL\DSL\config_builder;
use function Flow\ETL\DSL\count as count_agg;
use function Flow\ETL\DSL\data_frame;
use function Flow\ETL\DSL\first;
use function Flow\ETL\DSL\hash_group_by;
use function Flow\ETL\DSL\int_schema;
use function Flow\ETL\DSL\last;
use function Flow\ETL\DSL\lit;
use function Flow\ETL\DSL\max as max_agg;
use function Flow\ETL\DSL\min;
use function Flow\ETL\DSL\multiset_hash;
use function Flow\ETL\DSL\process_launcher;
use function Flow\ETL\DSL\ref;
use function Flow\ETL\DSL\schema;
use function Flow\ETL\DSL\str_schema;
use function Flow\ETL\DSL\string_agg;
use function Flow\ETL\DSL\sum;
use function Flow\Filesystem\DSL\native_local_filesystem;
use function Flow\Floe\DSL\from_floe;
use function Flow\Floe\DSL\to_floe;
use function Flow\Types\DSL\type_instance_of;
use function Flow\Types\DSL\type_integer;
use function Flow\Types\DSL\type_list;
use function glob;
use function intdiv;
use function max;
use function mkdir;
use function range;
use function sprintf;
use function var_export;

final class ShuffleGroupByTest extends FlowIntegrationTestCase
{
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
                    'k' => sprintf('k%02d', $id % 50),
                    'v' => ($id * 3) % 101,
                    's' => 's' . ($id % 7),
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

    /**
     * @return Generator<string, array{Closure(DataFrame): DataFrame}>
     */
    public static function order_sensitive_followers(): Generator
    {
        yield 'limit' => [static fn(DataFrame $frame): DataFrame => $frame->limit(5)];
        yield 'offset' => [static fn(DataFrame $frame): DataFrame => $frame->offset(45)];
        yield 'row index' => [static fn(DataFrame $frame): DataFrame => $frame->with(add_row_index('i'))];
        yield 'filter then limit' => [
            static fn(DataFrame $frame): DataFrame => $frame->filter(ref('v_sum')->greaterThan(lit(3000)))->limit(5),
        ];
    }

    public static function schema(): Schema
    {
        return schema(int_schema('id'), str_schema('k'), int_schema('v'), str_schema('s'));
    }

    /**
     * @return array<int, array<array-key, mixed>>
     */
    public static function byKey(Rows $rows): array
    {
        return SortedRows::of($rows, ref('k'))->toArray();
    }

    public function frame(?Launcher $launcher): DataFrame
    {
        return data_frame($launcher === null ? config_builder() : config_builder()->launcher($launcher))
            ->read(from_floe($this->cacheDir->suffix('/src/*.floe')));
    }

    public function launcher(): ProcessLauncher
    {
        return process_launcher(
            capacity(slots: 2, split_bytes: max(1, intdiv($this->fileBytes + 1, 2)), threshold_bytes: 1),
            exchange_root: $this->cacheDir,
        );
    }

    // only a worker creates the hand-back storage directory, the serial fallback never does
    public function assertRanInWorkers(): void
    {
        static::assertDirectoryExists($this->cacheDir->path() . '/flow-php-launch');
    }

    public function assertNoLeftover(): void
    {
        static::assertSame([], Launchers::runDirectories($this->cacheDir->path()));
        static::assertSame([], glob($this->cacheDir->path() . '/flow-php-launch/flow-php-rows/*') ?: []);
    }

    public function test_a_group_by_equals_the_serial_result(): void
    {
        $grouped = static fn(DataFrame $frame): DataFrame => $frame->groupBy(ref('k'))->aggregate(
            sum(ref('v')),
            count_agg(ref('v')),
            average(ref('v')),
            min(ref('v')),
            max_agg(ref('v')),
            first(ref('s')),
            last(ref('s')),
            collect(ref('v')),
            collect_unique(ref('v')),
            string_agg(ref('s')),
        );

        $serial = self::byKey($grouped($this->frame(null))->fetch());
        $parallel = self::byKey($grouped($this->frame($this->launcher()))->fetch());

        static::assertCount(50, $parallel);
        static::assertSame(var_export($serial, true), var_export($parallel, true));
        $this->assertRanInWorkers();
        $this->assertNoLeftover();
    }

    public function test_a_multiset_hash_merged_from_the_partials_of_every_worker_equals_the_serial_hash(): void
    {
        $grouped = static fn(DataFrame $frame): DataFrame => $frame->groupBy(ref('k'))->aggregate(
            multiset_hash(ref('id'), ref('v')),
            sum(ref('v')),
        );

        $serial = self::byKey($grouped($this->frame(null))->fetch());
        $parallel = self::byKey($grouped($this->frame($this->launcher()))->fetch());

        static::assertCount(50, $parallel);
        static::assertSame($serial, $parallel);
        $this->assertRanInWorkers();
        $this->assertNoLeftover();
    }

    public function test_a_count_after_a_group_by_collects_every_handed_back_count_from_wave_two(): void
    {
        $grouped = static fn(DataFrame $frame): DataFrame => $frame->groupBy(ref('k'))->aggregate(sum(ref('v')));

        static::assertSame(50, $grouped($this->frame($this->launcher()))->count());
        static::assertSame($grouped($this->frame(null))->count(), $grouped($this->frame($this->launcher()))->count());
        $this->assertRanInWorkers();
        $this->assertNoLeftover();
    }

    public function test_a_shuffle_that_writes_one_bucket_still_returns_its_rows(): void
    {
        $grouped = static fn(DataFrame $frame): DataFrame => $frame
            ->filter(ref('s')->equals(lit('s1')))
            ->groupBy(ref('s'))
            ->aggregate(sum(ref('v')), count_agg(ref('v')));

        $parallel = $grouped($this->frame($this->launcher()))->fetch()->toArray();

        static::assertCount(1, $parallel);
        static::assertSame(
            var_export($grouped($this->frame(null))->fetch()->toArray(), true),
            var_export($parallel, true),
        );
        $this->assertRanInWorkers();
        $this->assertNoLeftover();
    }

    public function test_a_global_aggregate_equals_the_serial_row(): void
    {
        $aggregated = static fn(DataFrame $frame): DataFrame => $frame->aggregate([
            sum(ref('v')),
            count_agg(ref('v')),
            first(ref('s')),
            last(ref('s')),
        ]);

        static::assertSame(
            var_export($aggregated($this->frame(null))->fetch()->toArray(), true),
            var_export($aggregated($this->frame($this->launcher()))->fetch()->toArray(), true),
        );
        $this->assertRanInWorkers();
        $this->assertNoLeftover();
    }

    public function test_a_global_aggregate_over_an_empty_input_yields_the_initial_row(): void
    {
        $aggregated = static fn(DataFrame $frame): DataFrame => $frame
            ->filter(ref('v')->greaterThan(lit(1_000_000)))
            ->aggregate([count_agg(ref('v')), sum(ref('v'))]);

        $parallel = $aggregated($this->frame($this->launcher()))->fetch()->toArray();

        static::assertSame([['v_count' => 0, 'v_sum' => null]], $parallel);
        static::assertSame($aggregated($this->frame(null))->fetch()->toArray(), $parallel);
        $this->assertRanInWorkers();
        $this->assertNoLeftover();
    }

    public function test_a_keyed_group_by_over_an_empty_input_yields_nothing(): void
    {
        $grouped = static fn(DataFrame $frame): DataFrame => $frame
            ->filter(ref('v')->greaterThan(lit(1_000_000)))
            ->groupBy(ref('k'))
            ->aggregate(sum(ref('v')));

        static::assertSame([], $grouped($this->frame($this->launcher()))->fetch()->toArray());
        static::assertSame([], $grouped($this->frame(null))->fetch()->toArray());
        $this->assertNoLeftover();
    }

    public function test_the_dataset_hash_of_a_write_after_a_group_by_equals_the_serial_hash(): void
    {
        $telemetry = new MemoryTelemetryContext();

        static::assertSame(
            '4070626d122555a45f08ec721366d1f1',
            $this
                ->frame(null)
                ->groupBy(ref('k'))
                ->aggregate(sum(ref('v')))
                ->write(to_floe($this->cacheDir->suffix('/serial/part-{part}.floe')))
                ->run(analyze()->withDatasetHash())
                ->datasetHash()
                ?->total
                ->value,
        );
        static::assertSame(
            '4070626d122555a45f08ec721366d1f1',
            data_frame(
                config_builder()
                    ->withTelemetry($telemetry->telemetry, $telemetry->options)
                    ->launcher($this->launcher())
                    ->build(),
            )
                ->read(from_floe($this->cacheDir->suffix('/src/*.floe')))
                ->groupBy(ref('k'))
                ->aggregate(sum(ref('v')))
                ->write(to_floe($this->cacheDir->suffix('/out/part-{part}.floe')))
                ->run(analyze()->withDatasetHash())
                ->datasetHash()
                ?->total
                ->value,
        );
        static::assertSame([], $telemetry->logs->entriesWithSeverity(Severity::WARN));
        $this->assertRanInWorkers();
        $this->assertNoLeftover();
    }

    public function test_the_partition_hashes_of_a_partitioned_write_after_a_group_by_equal_the_serial_ones(): void
    {
        $write = fn(DataFrame $frame, string $folder): Report => $frame
            ->groupBy([ref('k'), ref('s')])
            ->aggregate(sum(ref('v')))
            ->write(to_floe($this->cacheDir->suffix("/{$folder}/part-{part}.floe"))->partitionBy('s'))
            ->run(analyze()->withDatasetHash([ref('s')]));

        $serial = $write($this->frame(null), 'serial')->datasetHash();
        $parallel = $write($this->frame($this->launcher()), 'parallel')->datasetHash();

        static::assertNotNull($serial);
        static::assertNotNull($parallel);
        static::assertSame(SortedDatasetHash::of($serial), SortedDatasetHash::of($parallel));
        static::assertCount(7, $parallel->partitions);
        static::assertSame(
            350,
            array_sum(array_map(
                static fn(PartitionHash $partition): int => $partition->hash->rows,
                $parallel->partitions,
            )),
        );
        $this->assertRanInWorkers();
        $this->assertNoLeftover();
    }

    public function test_a_write_after_a_group_by_writes_parts_from_wave_two(): void
    {
        $this
            ->frame($this->launcher())
            ->groupBy(ref('k'))
            ->aggregate(sum(ref('v')), count_agg(ref('v')))
            ->write(to_floe($this->cacheDir->suffix('/out/part-{part}.floe')))
            ->run();

        static::assertGreaterThan(0, count(glob($this->cacheDir->path() . '/out/part-*.floe') ?: []));
        static::assertSame(
            var_export(
                self::byKey(
                    $this
                        ->frame(null)
                        ->groupBy(ref('k'))
                        ->aggregate(sum(ref('v')), count_agg(ref('v')))
                        ->fetch(),
                ),
                true,
            ),
            var_export(
                self::byKey(data_frame()->read(from_floe($this->cacheDir->suffix('/out/*.floe')))->fetch()),
                true,
            ),
        );
        static::assertSame([], WrittenFiles::temporaryOutputs($this->cacheDir));
        $this->assertRanInWorkers();
        $this->assertNoLeftover();
    }

    #[TestWith([true])]
    #[TestWith([false])]
    public function test_an_overwrite_after_a_group_by_over_an_empty_input_replaces_the_old_parts_with_none(
        bool $parallel,
    ): void {
        mkdir($this->cacheDir->path() . '/out');
        file_put_contents($this->cacheDir->path() . '/out/part-00007.floe', 'old');
        $launcher = new RecordingLauncher($this->launcher());

        $this
            ->frame($parallel ? $launcher : null)
            ->filter(ref('v')->greaterThan(lit(1_000_000)))
            ->groupBy(ref('k'))
            ->aggregate(sum(ref('v')))
            ->write(to_floe($this->cacheDir->suffix('/out/part-{part}.floe'))->saveMode(SaveMode::Overwrite))
            ->run();

        static::assertSame([], glob($this->cacheDir->path() . '/out/part-*.floe') ?: []);
        static::assertSame([], WrittenFiles::temporaryOutputs($this->cacheDir));

        if ($parallel) {
            // no row reaches a hand-back bucket, so the launched shuffle is the proof the workers ran
            static::assertInstanceOf(ShuffleLaunch::class, Launchers::cut($launcher, 0)->stage);
        }

        $this->assertNoLeftover();
    }

    public function test_a_failing_step_after_a_group_by_leaves_no_bucket_and_no_staging(): void
    {
        try {
            $this
                ->frame($this->launcher())
                ->groupBy(ref('k'))
                ->aggregate(sum(ref('v')))
                ->withColumn('id', lit(8))
                ->with(new ThrowingOnIdTransformer(8))
                ->write(to_floe($this->cacheDir->suffix('/out/part-{part}.floe')))
                ->run();
            static::fail('expected the step failure');
        } catch (RemoteStepException $failure) {
            static::assertStringStartsWith('Bucket ', $failure->getMessage());
        }

        static::assertNull($this->fs()->status($this->cacheDir->suffix('/out')));
        static::assertSame([], WrittenFiles::temporaryOutputs($this->cacheDir));
        $this->assertRanInWorkers();
        $this->assertNoLeftover();
    }

    public function test_a_failing_step_before_a_group_by_leaves_no_bucket(): void
    {
        try {
            $this
                ->frame($this->launcher())
                ->with(new ThrowingOnIdTransformer(1700))
                ->groupBy(ref('k'))
                ->aggregate(sum(ref('v')))
                ->fetch();
            static::fail('expected the step failure');
        } catch (RemoteStepException $failure) {
            static::assertStringStartsWith('Split 3 ', $failure->getMessage());
        }

        $this->assertRanInWorkers();
        $this->assertNoLeftover();
    }

    public function test_an_ended_read_failure_aggregates_what_was_read(): void
    {
        $failing = fn(): ReaderSwappedExtractor => new ReaderSwappedExtractor(
            from_floe($this->cacheDir->suffix('/src/*.floe'))->withBatchSize(100),
            new FailingReader(
                from_floe($this->cacheDir->suffix('/src/*.floe'))->withBatchSize(100)->reader(),
                2,
                'b.floe',
            ),
            max(1, intdiv($this->fileBytes + 1, 2)),
        );
        $grouped = static fn(?Launcher $launcher): DataFrame => data_frame(
            $launcher === null ? config_builder() : config_builder()->launcher($launcher),
        )
            ->read($failing())
            ->onError(new IgnoreError())
            ->groupBy(ref('k'))
            ->aggregate(sum(ref('v')), count_agg(ref('v')), last(ref('s')));

        $serial = self::byKey($grouped(null)->fetch());
        $parallel = self::byKey($grouped($this->launcher())->fetch());

        static::assertSame(var_export($serial, true), var_export($parallel, true));
        static::assertSame(1200, array_sum(type_list(type_integer())->assert(array_column($parallel, 'v_count'))));
        $this->assertRanInWorkers();
        $this->assertNoLeftover();
    }

    public function test_a_per_operation_group_by_config_reaches_the_workers(): void
    {
        $grouped = static fn(DataFrame $frame): DataFrame => $frame
            ->groupBy(ref('k'), hash_group_by()->memoryLimit(Unit::fromBytes(1)))
            ->aggregate(sum(ref('v')));
        $launcher = new RecordingLauncher($this->launcher());
        $frame = $grouped($this->frame($launcher));

        static::assertSame(
            var_export(self::byKey($grouped($this->frame(null))->fetch()), true),
            var_export(self::byKey($frame->fetch()), true),
        );

        static::assertSame(
            [HashRouting::class, [GroupByAggregationProcessor::class], [GroupByAggregationProcessor::class]],
            Launchers::shape(type_instance_of(ShuffleLaunch::class)->assert(Launchers::cut(
                $launcher,
                0,
            )->stage)->shuffle),
        );
        $this->assertRanInWorkers();
        $this->assertNoLeftover();
    }

    /**
     * @param Closure(DataFrame): DataFrame $follower
     */
    #[DataProvider('order_sensitive_followers')]
    public function test_a_group_by_before_an_order_sensitive_step_streams_in_the_parent(Closure $follower): void
    {
        $grouped = static fn(DataFrame $frame): DataFrame => $follower(
            $frame->groupBy(ref('k'))->aggregate(sum(ref('v'))),
        );
        $launcher = new RecordingLauncher($this->launcher());
        $parallel = $grouped($this->frame($launcher));

        static::assertSame(
            var_export($grouped($this->frame(null))->fetch()->toArray(), true),
            var_export($parallel->fetch()->toArray(), true),
        );
        static::assertSame(CutReason::ordered, Launchers::cut($launcher, 0)->end);
        static::assertInstanceOf(GroupByAggregationProcessor::class, Launchers::cut($launcher, 0)->from());
        $this->assertNoLeftover();
    }

    public function test_a_sort_between_a_group_by_and_a_limit_keeps_the_shuffle(): void
    {
        $grouped = static fn(DataFrame $frame): DataFrame => $frame
            ->groupBy(ref('k'))
            ->aggregate(sum(ref('v')))
            ->sortBy([ref('v_sum')->desc(), ref('k')])
            ->limit(5);
        $launcher = new RecordingLauncher($this->launcher());
        $parallel = $grouped($this->frame($launcher));

        static::assertSame(
            var_export($grouped($this->frame(null))->fetch()->toArray(), true),
            var_export($parallel->fetch()->toArray(), true),
        );
        static::assertInstanceOf(
            HashRouting::class,
            type_instance_of(ShuffleLaunch::class)->assert(Launchers::cut($launcher, 0)->stage)->shuffle?->routing,
        );
        $this->assertRanInWorkers();
        $this->assertNoLeftover();
    }
}
