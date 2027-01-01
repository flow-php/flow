<?php

declare(strict_types=1);

namespace Flow\ETL\Tests\Integration\Runtime\Read;

use Closure;
use DOMDocument;
use Flow\ETL\API\DataFrame;
use Flow\ETL\API\Transactional;
use Flow\ETL\Flow;
use Flow\ETL\Foundation\Describe\Json;
use Flow\ETL\Foundation\Exception\RemoteStepException;
use Flow\ETL\Foundation\StageName;
use Flow\ETL\Foundation\StageProgress;
use Flow\ETL\Foundation\VoidProgress;
use Flow\ETL\IO\Extractor;
use Flow\ETL\IO\Extractor\Criteria;
use Flow\ETL\IO\Extractor\ExtractorFactory;
use Flow\ETL\IO\Extractor\Signal;
use Flow\ETL\IO\Filesystem\SaveMode;
use Flow\ETL\Operators\Transformer\Limiting;
use Flow\ETL\Operators\Transformer\LimitTransformer;
use Flow\ETL\Operators\Transformer\ScalarFunctionFilterTransformer;
use Flow\ETL\Operators\Transformer\ScalarFunctionTransformer;
use Flow\ETL\Operators\Transformer\UntilTransformer;
use Flow\ETL\Runtime\ErrorHandler\IgnoreError;
use Flow\ETL\Runtime\ErrorHandler\SkipRows;
use Flow\ETL\Runtime\Executor\Executor;
use Flow\ETL\Runtime\Executor\RunCounts;
use Flow\ETL\Runtime\Executor\StepRunner;
use Flow\ETL\Runtime\Heartbeat\Pulse;
use Flow\ETL\Runtime\Launcher\Capacity;
use Flow\ETL\Runtime\Launcher\CutReason;
use Flow\ETL\Runtime\Launcher\LaunchCut;
use Flow\ETL\Runtime\Launcher\Launcher;
use Flow\ETL\Runtime\Launcher\ProcessLauncher;
use Flow\ETL\Runtime\Metrics\PartitionHash;
use Flow\ETL\Runtime\Metrics\Report;
use Flow\ETL\Runtime\Metrics\SourceStatistics;
use Flow\ETL\Runtime\Read\ParallelRead;
use Flow\ETL\Storage\FilesystemRowsStorage;
use Flow\ETL\Tests\Context\ExtractedRows;
use Flow\ETL\Tests\Context\FloeFilesContext;
use Flow\ETL\Tests\Context\Launchers;
use Flow\ETL\Tests\Context\MemoryTelemetryContext;
use Flow\ETL\Tests\Context\RowsStorageContext;
use Flow\ETL\Tests\Context\ShuffleScenarios;
use Flow\ETL\Tests\Context\SortedDatasetHash;
use Flow\ETL\Tests\Context\StageEntries;
use Flow\ETL\Tests\Context\WrittenFiles;
use Flow\ETL\Tests\Double\DescribedSpyStorage;
use Flow\ETL\Tests\Double\ExitingTransformer;
use Flow\ETL\Tests\Double\FailingReader;
use Flow\ETL\Tests\Double\FailingStatefulTransformer;
use Flow\ETL\Tests\Double\OutOfOrderLauncher;
use Flow\ETL\Tests\Double\ReaderSwappedExtractor;
use Flow\ETL\Tests\Double\RecordingHeartbeat;
use Flow\ETL\Tests\Double\RecordingTransaction;
use Flow\ETL\Tests\Double\RunningCountTransformer;
use Flow\ETL\Tests\Double\SplitCountingExtractor;
use Flow\ETL\Tests\Double\SpyLoader;
use Flow\ETL\Tests\Double\SteppingClock;
use Flow\ETL\Tests\Double\ThrowingOnIdTransformer;
use Flow\ETL\Tests\FlowIntegrationTestCase;
use Flow\ETL\Tests\Mother\LaunchCutMother;
use Flow\ETL\Tests\Mother\PhysicalPlanMother;
use Flow\ETL\Tests\Mother\PipelinesMother;
use Flow\ETL\Values\Column\PhpBackend;
use Flow\ETL\Values\Memory\Unit;
use Flow\ETL\Values\Rows;
use Flow\Filesystem\Path;
use Flow\Telemetry\Logger\Severity;
use Generator;
use LogicException;
use PHPUnit\Framework\Attributes\DataProvider;
use RuntimeException;
use Throwable;

use function array_filter;
use function array_map;
use function array_merge;
use function array_sum;
use function array_unique;
use function array_values;
use function count;
use function file_put_contents;
use function Flow\ETL\DSL\analyze;
use function Flow\ETL\DSL\array_to_rows;
use function Flow\ETL\DSL\concat;
use function Flow\ETL\DSL\config_builder;
use function Flow\ETL\DSL\count as count_agg;
use function Flow\ETL\DSL\data_frame;
use function Flow\ETL\DSL\flow_context;
use function Flow\ETL\DSL\from_array;
use function Flow\ETL\DSL\hash_join;
use function Flow\ETL\DSL\int_schema;
use function Flow\ETL\DSL\join_on;
use function Flow\ETL\DSL\lit;
use function Flow\ETL\DSL\overwrite;
use function Flow\ETL\DSL\ref;
use function Flow\ETL\DSL\row_number;
use function Flow\ETL\DSL\schema;
use function Flow\ETL\DSL\str_schema;
use function Flow\ETL\DSL\when;
use function Flow\ETL\DSL\window;
use function Flow\Filesystem\DSL\memory_filesystem;
use function Flow\Filesystem\DSL\native_local_filesystem;
use function Flow\Filesystem\DSL\path;
use function Flow\Floe\DSL\from_floe;
use function Flow\Floe\DSL\to_floe;
use function glob;
use function preg_grep;
use function range;
use function sort;
use function str_repeat;

final class ParallelReadTest extends FlowIntegrationTestCase
{
    protected function setUp(): void
    {
        parent::setUp();

        foreach (['a', 'b', 'c'] as $name) {
            FloeFilesContext::writeSections(native_local_filesystem(), $this->cacheDir->uri() . "/{$name}.floe", 2, 10);
        }
    }

    public function test_rows_equal_the_serial_read_in_split_order_under_reversed_completion(): void
    {
        $extractor = from_floe($this->cacheDir->suffix('/*.floe'));
        $launcher = new OutOfOrderLauncher(new Capacity(slots: 4, splitBytes: 200, thresholdBytes: 1), reversed: true);
        $storage = DescribedSpyStorage::over($this->cacheDir->suffix('/buckets'), 7);

        $rows = RowsStorageContext::rows(Launchers::launched(new ParallelRead($launcher, $storage)->rows(
            $extractor,
            flow_context(),
            new Criteria(),
            LaunchCutMother::readOnly($extractor),
            new VoidProgress(),
        )));
        $splits = count($extractor->splits(new Criteria(), 200));

        static::assertSame(ExtractedRows::of($extractor)->toArray(), $rows);
        static::assertGreaterThan(3, $splits);
        static::assertSame(range(0, $splits - 1), $launcher->published);
        static::assertTrue($launcher->destroyed);
        static::assertSame([], $storage->liveBuckets());
        static::assertSame([], glob($this->cacheDir->path() . '/buckets/flow-php-rows/*') ?: []);
    }

    public function test_a_read_without_steps_runs_its_workers_on_the_parent_backend(): void
    {
        $extractor = from_floe($this->cacheDir->suffix('/*.floe'));
        $launcher = new OutOfOrderLauncher(new Capacity(slots: 4, splitBytes: 200, thresholdBytes: 1));

        $rows = RowsStorageContext::rows(Launchers::launched(new ParallelRead($launcher, DescribedSpyStorage::over(
            $this->cacheDir->suffix('/buckets'),
            7,
        ))->rows(
            $extractor,
            flow_context(config_builder()->backend(new PhpBackend())->build()),
            new Criteria(),
            LaunchCutMother::readOnly($extractor),
            new VoidProgress(),
        )));

        static::assertSame(ExtractedRows::of($extractor)->toArray(), $rows);
        static::assertCount(1, $launcher->contexts);
        static::assertInstanceOf(PhpBackend::class, $launcher->contexts[0]->backend);
    }

    public function test_at_most_window_plus_slots_buckets_are_alive(): void
    {
        $extractor = from_floe($this->cacheDir->suffix('/*.floe'));
        $storage = DescribedSpyStorage::over($this->cacheDir->suffix('/buckets'), 7);

        RowsStorageContext::rows(Launchers::launched(new ParallelRead(
            new OutOfOrderLauncher(new Capacity(slots: 2, splitBytes: 200, thresholdBytes: 1)),
            $storage,
        )->rows(
            $extractor,
            flow_context(),
            new Criteria(),
            LaunchCutMother::readOnly($extractor),
            new VoidProgress(),
        )));

        static::assertLessThanOrEqual((2 * 2) + 2, $storage->peak);
    }

    public function test_stop_ends_the_read_and_leaves_no_bucket(): void
    {
        $launcher = new OutOfOrderLauncher(new Capacity(slots: 4, splitBytes: 200, thresholdBytes: 1));
        $storage = DescribedSpyStorage::over($this->cacheDir->suffix('/buckets'), 7);
        $extractor = from_floe($this->cacheDir->suffix('/*.floe'));
        $read = Launchers::launched(new ParallelRead($launcher, $storage)->rows(
            $extractor,
            flow_context(),
            new Criteria(),
            LaunchCutMother::readOnly($extractor),
            new VoidProgress(),
        ));
        $read->current();
        $published = count($launcher->published);

        $read->send(Signal::STOP);

        static::assertFalse($read->valid());
        static::assertSame($published, count($launcher->published));
        static::assertTrue($launcher->destroyed);
        static::assertSame([], $storage->liveBuckets());
        static::assertSame([], glob($this->cacheDir->path() . '/buckets/flow-php-rows/*') ?: []);
    }

    public function test_an_abandoned_read_leaves_no_bucket(): void
    {
        $launcher = new OutOfOrderLauncher(new Capacity(slots: 4, splitBytes: 200, thresholdBytes: 1));
        $extractor = from_floe($this->cacheDir->suffix('/*.floe'));
        $read = Launchers::launched(new ParallelRead($launcher, DescribedSpyStorage::over(
            $this->cacheDir->suffix('/buckets'),
            7,
        ))->rows(
            $extractor,
            flow_context(),
            new Criteria(),
            LaunchCutMother::readOnly($extractor),
            new VoidProgress(),
        ));
        $read->current();
        unset($read);

        static::assertTrue($launcher->destroyed);
        static::assertSame([], glob($this->cacheDir->path() . '/buckets/flow-php-rows/*') ?: []);
    }

    public function test_a_failing_split_fails_the_read_and_leaves_no_bucket(): void
    {
        $launcher = new OutOfOrderLauncher(new Capacity(slots: 4, splitBytes: 200, thresholdBytes: 1));
        $extractor = from_floe($this->cacheDir->suffix('/*.floe'));
        $extractor->schema();
        file_put_contents($this->cacheDir->path() . '/c.floe', 'not a floe file at all');

        try {
            foreach (Launchers::launched(new ParallelRead($launcher, DescribedSpyStorage::over(
                $this->cacheDir->suffix('/buckets'),
                7,
            ))->rows(
                $extractor,
                flow_context(),
                new Criteria(),
                LaunchCutMother::readOnly($extractor),
                new VoidProgress(),
            )) as $_) {
            }
            static::fail('expected the read to fail');
        } catch (RemoteStepException) {
        }

        static::assertTrue($launcher->destroyed);
        static::assertSame([], glob($this->cacheDir->path() . '/buckets/flow-php-rows/*') ?: []);
    }

    public function test_one_file_under_split_bytes_is_cut_so_every_worker_gets_a_split(): void
    {
        // ~10 MiB of 50 KiB strings: one file under the 128 MiB split_bytes, over four 4 MiB splits
        $schema = schema(int_schema('id'), str_schema('payload'));
        FloeFilesContext::writeAll(
            FloeFilesContext::files(native_local_filesystem())->create($this->cacheDir->suffix('/one.floe'), $schema),
            array_map(
                static fn(int $batch): Rows => array_to_rows(
                    array_map(
                        static fn(int $id): array => ['id' => $id, 'payload' => str_repeat('x', 50 << 10)],
                        range($batch * 50, ($batch * 50) + 49),
                    ),
                    $schema,
                ),
                range(0, 3),
            ),
        );
        $extractor = new SplitCountingExtractor(from_floe($this->cacheDir->suffix('/one.floe')));
        $launcher = new OutOfOrderLauncher(new Capacity(slots: 4, thresholdBytes: 1));

        static::assertSame(
            ExtractedRows::of($extractor)->toArray(),
            RowsStorageContext::rows(Launchers::launched(new ParallelRead($launcher, DescribedSpyStorage::over(
                $this->cacheDir->suffix('/buckets'),
                7,
            ))->rows(
                $extractor,
                flow_context(),
                new Criteria(),
                LaunchCutMother::readOnly($extractor),
                new VoidProgress(),
            ))),
        );
        static::assertSame([128 << 20, Capacity::MIN_SPLIT_BYTES], $extractor->targetBytes);
        static::assertSame(1, $launcher->launches);
    }

    public function test_a_small_input_is_cut_once_per_worker(): void
    {
        $extractor = new SplitCountingExtractor(from_floe($this->cacheDir->suffix('/*.floe')));
        $storage = DescribedSpyStorage::over($this->cacheDir->suffix('/buckets'), 7);

        static::assertSame(
            ExtractedRows::of($extractor)->toArray(),
            RowsStorageContext::rows(Launchers::launched(new ParallelRead(
                new OutOfOrderLauncher(new Capacity(slots: 4, thresholdBytes: 1)),
                $storage,
            )->rows(
                $extractor,
                flow_context(),
                new Criteria(),
                LaunchCutMother::readOnly($extractor),
                new VoidProgress(),
            ))),
        );
        static::assertSame([128 << 20, Capacity::MIN_SPLIT_BYTES], $extractor->targetBytes);
    }

    public function test_every_fallback_leaves_the_source_to_the_executor_without_cutting_splits(): void
    {
        $extractor = new SplitCountingExtractor(from_floe($this->cacheDir->suffix('/*.floe')));
        $storage = DescribedSpyStorage::over($this->cacheDir->suffix('/buckets'), 7);
        $memoryStorage = new FilesystemRowsStorage(memory_filesystem(), path('memory://buckets'), new PhpBackend());

        static::assertNull(new ParallelRead(new OutOfOrderLauncher(new Capacity(slots: 1)), $storage)->rows(
            $extractor,
            flow_context(),
            new Criteria(),
            LaunchCutMother::readOnly($extractor),
            new VoidProgress(),
        ));
        static::assertNull(new ParallelRead(new OutOfOrderLauncher(new Capacity(slots: 4)), $memoryStorage)->rows(
            $extractor,
            flow_context(),
            new Criteria(),
            LaunchCutMother::readOnly($extractor),
            new VoidProgress(),
        ));
        static::assertSame(0, $extractor->splits);

        $memory = memory_filesystem();
        FloeFilesContext::writeSections($memory, 'memory://a.floe', 1, 3);
        $undescribable = new SplitCountingExtractor(from_floe(path('memory://a.floe'), filesystem: $memory));

        static::assertNull(new ParallelRead(new OutOfOrderLauncher(new Capacity(slots: 4)), $storage)->rows(
            $undescribable,
            flow_context(),
            new Criteria(),
            LaunchCutMother::readOnly($undescribable),
            new VoidProgress(),
        ));
        static::assertSame(0, $undescribable->splits);

        $document = new DOMDocument();
        $document->loadXML('<root><a>1</a></root>');
        $undescribableConjunct = new OutOfOrderLauncher(new Capacity(slots: 4));

        static::assertNull(new ParallelRead($undescribableConjunct, $storage)->rows(
            $extractor,
            flow_context(),
            new Criteria()->withFilter(ref('id')->isNotNull()->and(lit($document->documentElement)->isNotNull())),
            LaunchCutMother::readOnly($extractor),
            new VoidProgress(),
        ));
        static::assertSame(0, $extractor->splits);
        static::assertSame(0, $undescribableConjunct->launches);

        $oneWorker = new OutOfOrderLauncher(new Capacity(slots: 4, splitBytes: 1 << 20));

        static::assertNull(new ParallelRead($oneWorker, $storage)->rows(
            $extractor,
            flow_context(),
            new Criteria(),
            LaunchCutMother::readOnly($extractor),
            new VoidProgress(),
        ));
        static::assertSame(1, $extractor->splits);
        static::assertSame(0, $oneWorker->launches);
    }

    public function test_a_filtered_read_runs_in_workers_and_equals_the_serial_read(): void
    {
        $extractor = new SplitCountingExtractor(from_floe($this->cacheDir->suffix('/*.floe')));
        $launcher = new OutOfOrderLauncher(new Capacity(slots: 4, splitBytes: 200, thresholdBytes: 1));
        $criteria = new Criteria()->withFilter(ref('id')->greaterThan(lit(15)));

        static::assertSame(
            ExtractedRows::of($extractor, flow_context(), $criteria)->toArray(),
            RowsStorageContext::rows(Launchers::launched(new ParallelRead($launcher, DescribedSpyStorage::over(
                $this->cacheDir->suffix('/buckets'),
                7,
            ))->rows(
                $extractor,
                flow_context(),
                $criteria,
                LaunchCutMother::readOnly($extractor),
                new VoidProgress(),
            ))),
        );
        static::assertSame(1, $launcher->launches);
        static::assertSame(1, $extractor->splits);
    }

    public function test_a_read_with_an_offset_runs_in_one_process_and_equals_the_serial_read(): void
    {
        $parallel = data_frame(config_builder()->launcher(
            new ProcessLauncher(
                new Capacity(slots: 4, splitBytes: 200, thresholdBytes: 1),
                exchangeRoot: $this->cacheDir,
            ),
        ))
            ->read(from_floe($this->cacheDir->suffix('/*.floe')))
            ->offset(25)
            ->fetch()
            ->toArray();

        static::assertSame(
            data_frame()
                ->read(from_floe($this->cacheDir->suffix('/*.floe')))
                ->offset(25)
                ->fetch()
                ->toArray(),
            $parallel,
        );
        static::assertCount(35, $parallel);
    }

    public function test_a_stateful_step_runs_in_the_parent_and_equals_the_serial_run(): void
    {
        static::assertSame(
            data_frame()
                ->read(from_floe($this->cacheDir->suffix('/*.floe')))
                ->with(new RunningCountTransformer('seen'))
                ->sortBy(ref('id'))
                ->fetch()
                ->toArray(),
            data_frame(config_builder()->launcher(
                new ProcessLauncher(
                    new Capacity(slots: 4, splitBytes: 200, thresholdBytes: 1),
                    exchangeRoot: $this->cacheDir,
                ),
            ))
                ->read(from_floe($this->cacheDir->suffix('/*.floe')))
                ->with(new RunningCountTransformer('seen'))
                ->sortBy(ref('id'))
                ->fetch()
                ->toArray(),
        );
    }

    public function test_a_step_failing_in_the_parent_leaves_no_worker_and_no_run_directory_while_its_exception_is_caught(): void
    {
        $ignoreArgs = ini_set('zend.exception_ignore_args', '0');

        try {
            data_frame(
                config_builder()
                    ->launcher(
                        new ProcessLauncher(
                            new Capacity(slots: 4, splitBytes: 200, thresholdBytes: 1),
                            exchangeRoot: $this->cacheDir,
                        ),
                    )
                    ->build(),
            )
                ->read(from_floe($this->cacheDir->suffix('/*.floe')))
                ->with(new FailingStatefulTransformer())
                ->fetch();
            static::fail('expected the parent step to fail');
        } catch (RuntimeException $e) {
            static::assertSame('parent step failed', $e->getMessage());
            static::assertSame([], Launchers::runDirectories($this->cacheDir->path()));
            static::assertSame([], Launchers::workersUnder($this->cacheDir->path()));
        } finally {
            ini_set('zend.exception_ignore_args', (string) $ignoreArgs);
        }
    }

    public function test_a_joined_frame_without_a_launcher_reads_through_the_outer_frames_launcher(): void
    {
        $right = new SplitCountingExtractor(from_floe($this->cacheDir->suffix('/*.floe')));

        data_frame(
            config_builder()
                ->join(hash_join()->broadcastLimit(Unit::fromBytes(1)))
                ->launcher(
                    new ProcessLauncher(
                        new Capacity(slots: 4, splitBytes: 200, thresholdBytes: 1),
                        exchangeRoot: $this->cacheDir,
                    ),
                )
                ->build(),
        )
            ->read(from_floe($this->cacheDir->suffix('/*.floe')))
            ->join(data_frame()->read($right)->rename('id', 'rid'), join_on(['id' => 'rid'], 'r_'))
            ->fetch();

        static::assertGreaterThan(0, $right->splits);
    }

    public function test_shipped_steps_equal_the_serial_run_in_order_under_reversed_completion(): void
    {
        $extractor = from_floe($this->cacheDir->suffix('/*.floe'));
        $prefix = LaunchCutMother::of(
            $extractor,
            new ScalarFunctionFilterTransformer(ref('id')->greaterThan(lit(15))),
            new ScalarFunctionTransformer('twice', ref('id')->multiply(lit(2))),
        );

        static::assertSame(
            RowsStorageContext::rows(new Executor()->executePipeline(
                PipelinesMother::root($extractor, $prefix->steps->steps),
                flow_context(),
            )),
            RowsStorageContext::rows(Launchers::launched(new ParallelRead(
                new OutOfOrderLauncher(new Capacity(slots: 4, splitBytes: 200, thresholdBytes: 1), reversed: true),
                DescribedSpyStorage::over($this->cacheDir->suffix('/buckets'), 7),
            )->rows($extractor, flow_context(), new Criteria(), $prefix, new VoidProgress()))),
        );
        static::assertSame(
            [ScalarFunctionFilterTransformer::class, ScalarFunctionTransformer::class],
            array_map(static fn(object $step): string => $step::class, $prefix->steps->steps),
        );
    }

    /**
     * @return Generator<string, array{Closure(): Limiting, int}>
     */
    public static function limits(): Generator
    {
        yield 'limit' => [static fn(): Limiting => new LimitTransformer(7), 7];
        yield 'until' => [static fn(): Limiting => new UntilTransformer(ref('id')->lessThan(lit(19))), 3];
    }

    /**
     * @param Closure(): Limiting $limit
     */
    #[DataProvider('limits')]
    public function test_a_limit_after_a_filter_is_local_in_workers_and_global_in_the_parent(
        Closure $limit,
        int $rows,
    ): void {
        $extractor = from_floe($this->cacheDir->suffix('/*.floe'));
        // a Limit/Until keeps state, so each run gets its own cut
        $cut = static fn(): LaunchCut => LaunchCutMother::of(
            $extractor,
            new ScalarFunctionFilterTransformer(ref('id')->greaterThan(lit(15))),
            $limit(),
        );
        $prefix = $cut();
        $serial = RowsStorageContext::rows(new StepRunner()->steps(
            $prefix->rest,
            new Executor()->executePipeline(PipelinesMother::root($extractor, $prefix->steps->steps), flow_context()),
            flow_context(),
        ));
        $prefix = $cut();
        $parallel = RowsStorageContext::rows(new StepRunner()->steps(
            $prefix->rest,
            Launchers::launched(new ParallelRead(
                new OutOfOrderLauncher(new Capacity(slots: 4, splitBytes: 200, thresholdBytes: 1)),
                DescribedSpyStorage::over($this->cacheDir->suffix('/buckets'), 7),
            )->rows($extractor, flow_context(), new Criteria(), $prefix, new VoidProgress())),
            flow_context(),
        ));

        static::assertCount($rows, $parallel);
        static::assertSame($serial, $parallel);
    }

    public function test_source_statistics_count_source_rows_not_output_rows(): void
    {
        $extractor = from_floe($this->cacheDir->suffix('/*.floe'));
        $counts = new RunCounts();

        RowsStorageContext::rows(Launchers::launched(new ParallelRead(
            new OutOfOrderLauncher(new Capacity(slots: 4, splitBytes: 200, thresholdBytes: 1)),
            DescribedSpyStorage::over($this->cacheDir->suffix('/buckets'), 7),
        )->rows(
            $extractor,
            flow_context(),
            new Criteria(),
            LaunchCutMother::of($extractor, new ScalarFunctionFilterTransformer(ref('id')->greaterThan(lit(15)))),
            new VoidProgress(),
            $counts,
        )));

        static::assertSame(60, $counts->statistics()[0]->rows);
        static::assertTrue($counts->statistics()[0]->complete);

        $limited = new RunCounts();

        RowsStorageContext::rows(Launchers::launched(new ParallelRead(
            new OutOfOrderLauncher(new Capacity(slots: 4, splitBytes: 200, thresholdBytes: 1)),
            DescribedSpyStorage::over($this->cacheDir->suffix('/buckets'), 7),
        )->rows(
            $extractor,
            flow_context(),
            new Criteria(),
            LaunchCutMother::of($extractor, new LimitTransformer(3)),
            new VoidProgress(),
            $limited,
        )));

        static::assertFalse($limited->statistics()[0]->complete);
    }

    public function test_a_step_failure_is_not_offered_as_an_extraction_error(): void
    {
        $extractor = from_floe($this->cacheDir->suffix('/*.floe'));
        $telemetry = new MemoryTelemetryContext();
        $thrown = null;

        try {
            RowsStorageContext::rows(Launchers::launched(new ParallelRead(
                new OutOfOrderLauncher(new Capacity(slots: 4, splitBytes: 200, thresholdBytes: 1)),
                DescribedSpyStorage::over($this->cacheDir->suffix('/buckets'), 7),
            )->rows(
                $extractor,
                $telemetry->flowContext,
                new Criteria(),
                LaunchCutMother::of($extractor, new ThrowingOnIdTransformer(8)),
                new VoidProgress(),
            )));
        } catch (RemoteStepException $e) {
            $thrown = $e;
        }

        static::assertNotNull($thrown);
        static::assertStringContainsString('transformer failed on id 8', $thrown->getMessage());
        static::assertSame([], $telemetry->logs->entriesContaining('Error during extraction.'));
    }

    public function test_a_step_failure_stops_the_launch_before_the_pending_buckets_are_removed(): void
    {
        $extractor = from_floe($this->cacheDir->suffix('/*.floe'));
        $launcher = new OutOfOrderLauncher(new Capacity(slots: 2, splitBytes: 200, thresholdBytes: 1));
        $storage = DescribedSpyStorage::over($this->cacheDir->suffix('/buckets'), 7);
        $storage->watched = $launcher;

        try {
            RowsStorageContext::rows(Launchers::launched(new ParallelRead($launcher, $storage)->rows(
                $extractor,
                flow_context(),
                new Criteria(),
                LaunchCutMother::of($extractor, new ThrowingOnIdTransformer(1)),
                new VoidProgress(),
            )));
            static::fail('expected the step failure');
        } catch (RemoteStepException) {
        }

        static::assertSame([], $storage->removedDuringLaunch);
        static::assertSame([], glob($this->cacheDir->path() . '/buckets/flow-php-rows/*') ?: []);
    }

    public function test_an_ended_read_failure_keeps_what_the_split_produced(): void
    {
        $floe = from_floe($this->cacheDir->suffix('/*.floe'))->withBatchSize(5);
        $extractor = new ReaderSwappedExtractor($floe, new FailingReader($floe->reader(), 1, 'c.floe'));
        $context = flow_context()->withErrorHandler(new IgnoreError());
        $prefix = LaunchCutMother::of($extractor);
        $serial = RowsStorageContext::rows(new Executor()->executePipeline(
            PipelinesMother::root($extractor, $prefix->steps->steps),
            $context,
        ));
        $parallel = RowsStorageContext::rows(Launchers::launched(new ParallelRead(
            new OutOfOrderLauncher(new Capacity(slots: 4, splitBytes: 200, thresholdBytes: 1)),
            DescribedSpyStorage::over($this->cacheDir->suffix('/buckets'), 7),
        )->rows($extractor, $context, new Criteria(), $prefix, new VoidProgress())));

        static::assertSame($serial, $parallel);
        static::assertGreaterThan(40, count($parallel));
        static::assertLessThan(60, count($parallel));
    }

    public function test_a_propagated_read_failure_fails_the_run(): void
    {
        $floe = from_floe($this->cacheDir->suffix('/*.floe'))->withBatchSize(5);
        $extractor = new ReaderSwappedExtractor($floe, new FailingReader($floe->reader(), 1, 'c.floe'));

        $this->expectException(RemoteStepException::class);
        $this->expectExceptionMessageIsOrContains('reader failed');

        RowsStorageContext::rows(Launchers::launched(new ParallelRead(
            new OutOfOrderLauncher(new Capacity(slots: 4, splitBytes: 200, thresholdBytes: 1)),
            DescribedSpyStorage::over($this->cacheDir->suffix('/buckets'), 7),
        )->rows(
            $extractor,
            flow_context(),
            new Criteria(),
            LaunchCutMother::readOnly($extractor),
            new VoidProgress(),
        )));
    }

    public function test_a_crashed_worker_is_never_offered_and_fails_the_run_with_no_remote_class(): void
    {
        $extractor = from_floe($this->cacheDir->suffix('/*.floe'));
        $context = flow_context()->withErrorHandler(new SkipRows());
        $thrown = null;

        try {
            RowsStorageContext::rows(Launchers::launched(new ParallelRead(
                new ProcessLauncher(new Capacity(slots: 2, splitBytes: 200, thresholdBytes: 1), null, $this->cacheDir),
                DescribedSpyStorage::over($this->cacheDir->suffix('/buckets'), 7),
            )->rows(
                $extractor,
                $context,
                new Criteria(),
                LaunchCutMother::of($extractor, new ExitingTransformer()),
                new VoidProgress(),
            )));
        } catch (RemoteStepException $e) {
            $thrown = $e;
        }

        static::assertNotNull($thrown);
        static::assertNull($thrown->remoteClass());
        static::assertMatchesRegularExpression(
            '/^Split \d+ failed in a shipped step:\nTask \d+ failed with status \d+:\n.*worker gave up/s',
            $thrown->getMessage(),
        );
    }

    public function test_a_step_failing_in_a_worker_fails_the_run_with_the_serial_failure_and_logs_it_once(): void
    {
        $serialTelemetry = new MemoryTelemetryContext();
        $parallelTelemetry = new MemoryTelemetryContext();
        $serial = null;
        $parallel = null;

        try {
            data_frame($serialTelemetry->config)
                ->read(from_floe($this->cacheDir->suffix('/*.floe')))
                ->with(new ThrowingOnIdTransformer(8))
                ->run();
        } catch (Throwable $e) {
            $serial = $e;
        }

        try {
            data_frame(
                config_builder()
                    ->withTelemetry($parallelTelemetry->telemetry, $parallelTelemetry->options)
                    ->launcher(
                        new ProcessLauncher(
                            new Capacity(slots: 4, splitBytes: 200, thresholdBytes: 1),
                            exchangeRoot: $this->cacheDir,
                        ),
                    )
                    ->build(),
            )
                ->read(from_floe($this->cacheDir->suffix('/*.floe')))
                ->with(new ThrowingOnIdTransformer(8))
                ->run();
        } catch (Throwable $e) {
            $parallel = $e;
        }

        static::assertNotNull($serial);
        static::assertInstanceOf(RemoteStepException::class, $parallel);
        static::assertSame($serial::class, $parallel->remoteClass());
        static::assertStringContainsString($serial::class . ': ' . $serial->getMessage(), $parallel->getMessage());
        static::assertNull($parallel->getPrevious());
        static::assertCount(1, $serialTelemetry->logs->entriesContaining('Error during ETL pipeline execution.'));
        static::assertCount(1, $parallelTelemetry->logs->entriesContaining('Error during ETL pipeline execution.'));
    }

    public function test_a_read_failing_in_a_worker_fails_the_run_with_the_serial_failure_and_logs_it_once(): void
    {
        $floe = from_floe($this->cacheDir->suffix('/*.floe'))->withBatchSize(5);
        $extractor = new ReaderSwappedExtractor($floe, new FailingReader($floe->reader(), 1, 'c.floe'));
        $serialTelemetry = new MemoryTelemetryContext();
        $parallelTelemetry = new MemoryTelemetryContext();
        $serial = null;
        $parallel = null;

        try {
            data_frame($serialTelemetry->config)->read($extractor)->run();
        } catch (Throwable $e) {
            $serial = $e;
        }

        try {
            data_frame(
                config_builder()
                    ->withTelemetry($parallelTelemetry->telemetry, $parallelTelemetry->options)
                    ->launcher(
                        new ProcessLauncher(
                            new Capacity(slots: 4, splitBytes: 200, thresholdBytes: 1),
                            exchangeRoot: $this->cacheDir,
                        ),
                    )
                    ->build(),
            )
                ->read($extractor)->run();
        } catch (Throwable $e) {
            $parallel = $e;
        }

        static::assertNotNull($serial);
        static::assertInstanceOf(RemoteStepException::class, $parallel);
        static::assertSame($serial::class, $parallel->remoteClass());
        static::assertStringContainsString($serial::class . ': ' . $serial->getMessage(), $parallel->getMessage());
        static::assertNull($parallel->getPrevious());
        static::assertCount(1, $serialTelemetry->logs->entriesContaining('Error during extraction.'));
        static::assertCount(1, $parallelTelemetry->logs->entriesContaining('Error during extraction.'));
    }

    public function test_parts_written_by_workers_equal_the_serial_part(): void
    {
        $extractor = from_floe($this->cacheDir->suffix('/*.floe'));
        RowsStorageContext::rows(new Executor()->executePipeline(
            PipelinesMother::root($extractor, [to_floe($this->cacheDir->suffix('/serial/part-{part}.floe'))]),
            flow_context(),
        ));
        $parallel = LaunchCutMother::countingOnly(
            $extractor,
            to_floe($this->cacheDir->suffix('/parallel/part-{part}.floe')),
        );

        $handedBack = RowsStorageContext::rows(Launchers::launched(new ParallelRead(
            new OutOfOrderLauncher(new Capacity(slots: 2, splitBytes: 200, thresholdBytes: 1), reversed: true),
            DescribedSpyStorage::over($this->cacheDir->suffix('/buckets'), 7),
        )->rows($extractor, flow_context(), new Criteria(), $parallel, new VoidProgress())));

        // an empty split writes no part, so the names carry the split index with gaps
        $parts = WrittenFiles::under($this->cacheDir->suffix('/parallel'));

        // the parent only counts: 60 rows cross as zero-column batches
        static::assertCount(60, $handedBack);
        static::assertSame([], array_filter($handedBack));
        static::assertGreaterThan(1, count($parts));
        static::assertSame($parts, array_values(preg_grep('/^part-\d{5}\.floe$/', $parts) ?: []));
        static::assertSame(['part-00000.floe'], WrittenFiles::under($this->cacheDir->suffix('/serial')));
        static::assertSame(
            ExtractedRows::of(from_floe($this->cacheDir->suffix('/serial/part-00000.floe')))->toArray(),
            ExtractedRows::of(from_floe($this->cacheDir->suffix('/parallel/part-*.floe')))->toArray(),
        );
        static::assertSame([], WrittenFiles::temporaryOutputs($this->cacheDir));
    }

    public function test_every_part_has_the_same_floe_schema(): void
    {
        $extractor = from_floe($this->cacheDir->suffix('/*.floe'));

        RowsStorageContext::rows(Launchers::launched(new ParallelRead(
            new OutOfOrderLauncher(new Capacity(slots: 2, splitBytes: 200, thresholdBytes: 1)),
            DescribedSpyStorage::over($this->cacheDir->suffix('/buckets'), 7),
        )->rows(
            $extractor,
            flow_context(),
            new Criteria(),
            LaunchCutMother::of($extractor, to_floe($this->cacheDir->suffix('/parallel/part-{part}.floe'))),
            new VoidProgress(),
        )));

        $schemas = [];

        foreach (WrittenFiles::under($this->cacheDir->suffix('/parallel')) as $part) {
            $schemas[] = from_floe($this->cacheDir->suffix('/parallel/' . $part))->schema()->normalize();
        }

        static::assertCount(6, $schemas);
        static::assertCount(
            1,
            array_unique(array_map(static fn(array $schema): string => Json::encode($schema), $schemas)),
        );
    }

    public function test_a_failed_task_leaves_no_part_and_no_staging(): void
    {
        $extractor = from_floe($this->cacheDir->suffix('/*.floe'));

        try {
            RowsStorageContext::rows(Launchers::launched(new ParallelRead(
                new OutOfOrderLauncher(new Capacity(slots: 2, splitBytes: 200, thresholdBytes: 1)),
                DescribedSpyStorage::over($this->cacheDir->suffix('/buckets'), 7),
            )->rows(
                $extractor,
                flow_context(),
                new Criteria(),
                LaunchCutMother::of(
                    $extractor,
                    new ThrowingOnIdTransformer(8),
                    to_floe($this->cacheDir->suffix('/parallel/part-{part}.floe')),
                ),
                new VoidProgress(),
            )));
            static::fail('expected the step failure');
        } catch (RemoteStepException) {
        }

        // the temporary output sat inside the destination directory, which may stay behind, empty
        static::assertSame([], WrittenFiles::under($this->cacheDir->suffix('/parallel')));
        static::assertSame([], WrittenFiles::temporaryOutputs($this->cacheDir));
    }

    public function test_an_abandoned_run_leaves_no_staging(): void
    {
        $extractor = from_floe($this->cacheDir->suffix('/*.floe'));
        $read = Launchers::launched(new ParallelRead(
            new OutOfOrderLauncher(new Capacity(slots: 2, splitBytes: 200, thresholdBytes: 1)),
            DescribedSpyStorage::over($this->cacheDir->suffix('/buckets'), 7),
        )->rows(
            $extractor,
            flow_context(),
            new Criteria(),
            LaunchCutMother::of(
                $extractor,
                new ScalarFunctionFilterTransformer(ref('id')->greaterThan(lit(15))),
                to_floe($this->cacheDir->suffix('/parallel/part-{part}.floe')),
            ),
            new VoidProgress(),
        ));
        $read->current();
        unset($read);

        // the temporary output sat inside the destination directory, which may stay behind, empty
        static::assertSame([], WrittenFiles::under($this->cacheDir->suffix('/parallel')));
        static::assertSame([], WrittenFiles::temporaryOutputs($this->cacheDir));
    }

    public function test_a_single_file_destination_writes_in_the_parent(): void
    {
        $extractor = from_floe($this->cacheDir->suffix('/*.floe'));
        $loader = to_floe($this->cacheDir->suffix('/out.floe'));
        $prefix = LaunchCutMother::of($extractor, $loader);

        static::assertSame(CutReason::single, $prefix->end);
        static::assertSame([$loader], $prefix->rest->steps);

        RowsStorageContext::rows(new StepRunner()->steps(
            $prefix->rest,
            Launchers::launched(new ParallelRead(
                new OutOfOrderLauncher(new Capacity(slots: 2, splitBytes: 200, thresholdBytes: 1)),
                DescribedSpyStorage::over($this->cacheDir->suffix('/buckets'), 7),
            )->rows($extractor, flow_context(), new Criteria(), $prefix, new VoidProgress())),
            flow_context(),
        ));

        static::assertCount(60, ExtractedRows::of(from_floe($this->cacheDir->suffix('/out.floe')))->toArray());
    }

    public function test_an_ended_read_failure_commits_the_parts_produced_before_it(): void
    {
        $floe = from_floe($this->cacheDir->suffix('/*.floe'))->withBatchSize(5);
        $extractor = new ReaderSwappedExtractor($floe, new FailingReader($floe->reader(), 1, 'c.floe'));
        $context = flow_context()->withErrorHandler(new IgnoreError());

        RowsStorageContext::rows(Launchers::launched(new ParallelRead(
            new OutOfOrderLauncher(new Capacity(slots: 2, splitBytes: 200, thresholdBytes: 1)),
            DescribedSpyStorage::over($this->cacheDir->suffix('/buckets'), 7),
        )->rows(
            $extractor,
            $context,
            new Criteria(),
            LaunchCutMother::of($extractor, to_floe($this->cacheDir->suffix('/parallel/part-{part}.floe'))),
            new VoidProgress(),
        )));

        $parts = WrittenFiles::under($this->cacheDir->suffix('/parallel'));

        static::assertCount(5, $parts);
        static::assertCount(
            5,
            ExtractedRows::of(from_floe($this->cacheDir->suffix('/parallel/' . $parts[4])))->toArray(),
        );
        static::assertCount(
            45,
            ExtractedRows::of(from_floe($this->cacheDir->suffix('/parallel/part-*.floe')))->toArray(),
        );
        static::assertSame([], WrittenFiles::temporaryOutputs($this->cacheDir));
    }

    public function test_parts_of_completed_tasks_are_committed_after_a_stop(): void
    {
        $extractor = from_floe($this->cacheDir->suffix('/*.floe'));
        $read = Launchers::launched(new ParallelRead(
            new OutOfOrderLauncher(new Capacity(slots: 2, splitBytes: 200, thresholdBytes: 1)),
            DescribedSpyStorage::over($this->cacheDir->suffix('/buckets'), 7),
        )->rows(
            $extractor,
            flow_context(),
            new Criteria(),
            LaunchCutMother::of(
                $extractor,
                new ScalarFunctionFilterTransformer(ref('id')->greaterThan(lit(15))),
                to_floe($this->cacheDir->suffix('/parallel/part-{part}.floe')),
            ),
            new VoidProgress(),
        ));
        $read->current();
        $read->send(Signal::STOP);

        static::assertFalse($read->valid());
        static::assertCount(1, WrittenFiles::under($this->cacheDir->suffix('/parallel')));
        static::assertSame([], WrittenFiles::temporaryOutputs($this->cacheDir));
    }

    public function test_count_only_batches_feed_the_report(): void
    {
        $storage = DescribedSpyStorage::over($this->cacheDir->suffix('/buckets'), 7);
        $launcher = new ProcessLauncher(
            new Capacity(slots: 2, splitBytes: 200, thresholdBytes: 1),
            exchangeRoot: $this->cacheDir,
            rows: $storage,
        );

        static::assertSame(
            60,
            data_frame(config_builder()->launcher($launcher))
                ->read(from_floe($this->cacheDir->suffix('/*.floe')))
                ->write(to_floe($this->cacheDir->suffix('/parallel/part-{part}.floe')))
                ->run(analyze())
                ->statistics()
                ->totalRows(),
        );
        static::assertSame([], $storage->liveBuckets());
        static::assertSame([], glob($this->cacheDir->path() . '/buckets/flow-php-rows/*') ?: []);
        static::assertCount(6, WrittenFiles::under($this->cacheDir->suffix('/parallel')));
    }

    public function test_the_dataset_hash_of_parallel_writes_equals_the_serial_hash(): void
    {
        $telemetry = new MemoryTelemetryContext();

        static::assertSame(
            '4e33fd60017e9dff7cf18474f1895c0f',
            data_frame()
                ->read(from_floe($this->cacheDir->suffix('/*.floe')))
                ->write(to_floe($this->cacheDir->suffix('/serial/part-{part}.floe')))
                ->run(analyze()->withDatasetHash())
                ->datasetHash()
                ?->total
                ->value,
        );
        static::assertSame(
            '4e33fd60017e9dff7cf18474f1895c0f',
            data_frame(
                config_builder()
                    ->withTelemetry($telemetry->telemetry, $telemetry->options)
                    ->launcher(
                        new ProcessLauncher(
                            new Capacity(slots: 2, splitBytes: 200, thresholdBytes: 1),
                            exchangeRoot: $this->cacheDir,
                        ),
                    )
                    ->build(),
            )
                ->read(from_floe($this->cacheDir->suffix('/*.floe')))
                ->write(to_floe($this->cacheDir->suffix('/parallel/part-{part}.floe')))
                ->run(analyze()->withDatasetHash())
                ->datasetHash()
                ?->total
                ->value,
        );
        static::assertCount(6, WrittenFiles::under($this->cacheDir->suffix('/parallel')));
        static::assertSame([], $telemetry->logs->entriesWithSeverity(Severity::WARN));
    }

    public function test_the_partition_hashes_of_a_parallel_partitioned_write_equal_the_serial_ones(): void
    {
        $write = fn(Flow $flow, string $folder): Report => $flow
            ->read(from_floe($this->cacheDir->suffix('/*.floe')))
            ->withColumn('date', concat(lit('2026-11-2'), ref('id')->mod(3)->cast('string')))
            ->withColumn('country', when(ref('id')->isEven(), lit('PL'), lit('DE')))
            ->write(to_floe($this->cacheDir->suffix("/{$folder}/part-{part}.floe"))->partitionBy(['date', 'country']))
            ->run(analyze()->withDatasetHash([ref('date'), ref('country')]));

        $serial = $write(data_frame(), 'serial')->datasetHash();
        $parallel = $write(
            data_frame(
                config_builder()
                    ->launcher(
                        new ProcessLauncher(
                            new Capacity(slots: 2, splitBytes: 200, thresholdBytes: 1),
                            exchangeRoot: $this->cacheDir,
                        ),
                    )
                    ->build(),
            ),
            'parallel',
        )->datasetHash();

        static::assertNotNull($serial);
        static::assertNotNull($parallel);
        static::assertSame(SortedDatasetHash::of($serial), SortedDatasetHash::of($parallel));
        static::assertCount(6, $parallel->partitions);
        static::assertSame(
            60,
            array_sum(array_map(
                static fn(PartitionHash $partition): int => $partition->hash->rows,
                $parallel->partitions,
            )),
        );
        static::assertGreaterThan(
            count(WrittenFiles::under($this->cacheDir->suffix('/serial'))),
            count(WrittenFiles::under($this->cacheDir->suffix('/parallel'))),
        );
    }

    public function test_a_count_after_a_filter_hands_back_no_rows(): void
    {
        $storage = DescribedSpyStorage::over($this->cacheDir->suffix('/buckets'), 7);
        $launcher = new ProcessLauncher(
            new Capacity(slots: 2, splitBytes: 200, thresholdBytes: 1),
            exchangeRoot: $this->cacheDir,
            rows: $storage,
        );

        static::assertSame(
            data_frame()
                ->read(from_floe($this->cacheDir->suffix('/*.floe')))
                ->filter(ref('id')->greaterThan(lit(15)))
                ->count(),
            data_frame(config_builder()->launcher($launcher))
                ->read(from_floe($this->cacheDir->suffix('/*.floe')))
                ->filter(ref('id')->greaterThan(lit(15)))
                ->count(),
        );
        static::assertSame(0, $storage->peak);
    }

    public function test_a_count_after_a_filter_that_matches_no_row_is_zero(): void
    {
        $storage = DescribedSpyStorage::over($this->cacheDir->suffix('/buckets'), 7);
        $launcher = new ProcessLauncher(
            new Capacity(slots: 2, splitBytes: 200, thresholdBytes: 1),
            exchangeRoot: $this->cacheDir,
            rows: $storage,
        );

        static::assertSame(
            0,
            data_frame(config_builder()->launcher($launcher))
                ->read(from_floe($this->cacheDir->suffix('/*.floe')))
                ->filter(ref('id')->greaterThan(lit(1000)))
                ->count(),
        );
        static::assertSame(0, $storage->peak);
    }

    public function test_a_count_next_to_a_part_write_hands_back_no_rows(): void
    {
        $storage = DescribedSpyStorage::over($this->cacheDir->suffix('/buckets'), 7);
        $launcher = new ProcessLauncher(
            new Capacity(slots: 2, splitBytes: 200, thresholdBytes: 1),
            exchangeRoot: $this->cacheDir,
            rows: $storage,
        );

        static::assertSame(
            data_frame()
                ->read(from_floe($this->cacheDir->suffix('/*.floe')))
                ->filter(ref('id')->greaterThan(lit(15)))
                ->write(to_floe($this->cacheDir->suffix('/serial/part-{part}.floe')))
                ->count(),
            data_frame(config_builder()->launcher($launcher))
                ->read(from_floe($this->cacheDir->suffix('/*.floe')))
                ->filter(ref('id')->greaterThan(lit(15)))
                ->write(to_floe($this->cacheDir->suffix('/parallel/part-{part}.floe')))
                ->count(),
        );
        static::assertSame(
            ShuffleScenarios::sorted(
                array_values(ExtractedRows::of(from_floe($this->cacheDir->suffix('/serial/*.floe')))->toArray()),
            ),
            ShuffleScenarios::sorted(
                array_values(ExtractedRows::of(from_floe($this->cacheDir->suffix('/parallel/*.floe')))->toArray()),
            ),
        );
        static::assertSame(0, $storage->peak);
    }

    public function test_the_report_has_the_peak_of_every_worker(): void
    {
        $launcher = new ProcessLauncher(
            new Capacity(slots: 2, splitBytes: 200, thresholdBytes: 1),
            exchangeRoot: $this->cacheDir,
            maxTasksPerWorker: 1,
        );

        $processes = data_frame(config_builder()->launcher($launcher))
            ->read(from_floe($this->cacheDir->suffix('/*.floe')))
            ->write(to_floe($this->cacheDir->suffix('/parallel/part-{part}.floe')))
            ->run(analyze())
            ->statistics()
            ->processes;

        // three files split at 200 bytes are 12 tasks, and each ran in a worker of its own
        static::assertCount(12, $processes->workers);

        foreach ($processes->workers as $peak) {
            static::assertGreaterThan(0, $peak->inBytes());
        }

        static::assertGreaterThan($processes->parent->inBytes(), $processes->peakSum()->inBytes());
    }

    public function test_the_rows_wave_one_read_stay_in_the_heartbeat_after_wave_two_reported(): void
    {
        $recording = new RecordingHeartbeat();
        $config = config_builder()
            ->launcher(
                new ProcessLauncher(
                    new Capacity(slots: 2, splitBytes: 200, thresholdBytes: 1),
                    exchangeRoot: $this->cacheDir,
                ),
            )
            ->heartbeat($recording, everySeconds: 1)
            ->build();

        $grouped = data_frame($config)
            ->read(from_floe($this->cacheDir->suffix('/*.floe')))
            ->groupBy(ref('id'))
            ->aggregate(count_agg(ref('id')))
            ->fetch();
        ($config->heartbeat() ?? throw new LogicException('a heartbeat is configured'))->beatNow();

        static::assertCount(20, $grouped);
        static::assertSame(60, $recording->pulses()[count($recording->pulses()) - 1]->rowsRead);
        static::assertDirectoryExists($this->cacheDir->path() . '/flow-php-launch');
    }

    /**
     * @return Generator<string, array{Closure(DataFrame): DataFrame}>
     */
    public static function writesCommittedByTheParent(): Generator
    {
        yield 'after the read' => [static fn(DataFrame $frame): DataFrame => $frame];
        yield 'after a shuffle' => [
            static fn(DataFrame $frame): DataFrame => $frame->withColumn(
                'rn',
                row_number()->over(window()->partitionBy(ref('id'))->orderBy(ref('id'))),
            ),
        ];
    }

    /**
     * @param Closure(DataFrame): DataFrame $before
     */
    #[DataProvider('writesCommittedByTheParent')]
    public function test_the_parent_beats_while_it_commits_the_files_the_workers_wrote(Closure $before): void
    {
        $recording = new RecordingHeartbeat();
        $out = $this->cacheDir->suffix('/out/');

        $before(
            data_frame(Launchers::listenedConfig($this->cacheDir, $recording))
                ->read(from_floe($this->cacheDir->suffix('/*.floe'))),
        )
            ->write(
                to_floe($out->suffix('part-{part}.floe'))->partitionBy('id', writeColumns: true)->saveMode(overwrite()),
            )->run();

        $commits = StageEntries::named($recording->pulses(), StageName::commit);
        $counts = array_map(static fn(array $entries): int => $entries[0]->count, $commits);
        $sorted = $counts;
        sort($sorted);
        $last = $commits[count($commits) - 1] ?? [];

        static::assertCount(1, $last);
        static::assertSame(
            [$last[0]->id],
            array_values(array_unique(array_map(static fn(array $entries): ?int => $entries[0]->id, $commits))),
        );
        static::assertSame($sorted, $counts);
        static::assertSame(count(WrittenFiles::under($out)), $last[0]->count);
        static::assertSame($out->location(), $last[0]->subject);
    }

    public function test_a_write_in_the_workers_has_a_write_entry_with_every_row(): void
    {
        $recording = new RecordingHeartbeat();

        $report = data_frame(Launchers::listenedConfig($this->cacheDir, $recording))
            ->read(from_floe($this->cacheDir->suffix('/*.floe')))
            ->write(to_floe($this->cacheDir->suffix('/out/part-{part}.floe'))->saveMode(overwrite()))
            ->run(analyze());

        $last = $recording->pulses()[count($recording->pulses()) - 1] ?? throw new LogicException('the run beat');
        $written = array_values(array_filter(
            $last->stages,
            static fn(StageProgress $stage): bool => (
                $stage->name === StageName::write
                || $stage->name === StageName::commit
            ),
        ));

        static::assertNotSame([], $report->statistics()->processes->workers);
        static::assertSame(
            [[StageName::write, 60, true, true], [StageName::commit, true]],
            array_map(static fn(StageProgress $stage): array => (
                $stage->name === StageName::write
                    ? [$stage->name, $stage->count, $stage->startedAtSeconds !== null, $stage->endedAtSeconds !== null]
                    : [$stage->name, $stage->endedAtSeconds !== null]
            ), $written),
        );
    }

    public function test_a_transaction_after_a_parallel_read_has_a_write_entry_for_each_child(): void
    {
        $recording = new RecordingHeartbeat();
        $spy = new SpyLoader();

        $report = data_frame(Launchers::listenedConfig($this->cacheDir, $recording))
            ->read(from_floe($this->cacheDir->suffix('/*.floe')))
            ->write(
                new Transactional(
                    new RecordingTransaction(),
                    to_floe($this->cacheDir->suffix('/out/part-{part}.floe'))->saveMode(overwrite()),
                    $spy,
                ),
            )
            ->run(analyze());

        $last = $recording->pulses()[count($recording->pulses()) - 1] ?? throw new LogicException('the run beat');

        static::assertNotSame([], $report->statistics()->processes->workers);
        static::assertSame(
            [
                [StageName::write,  60,   true, true],
                [StageName::commit, true, true],
                [StageName::write,  60,   true, true],
            ],
            array_map(static fn(StageProgress $stage): array => (
                $stage->name === StageName::write
                    ? [$stage->name, $stage->count, $stage->startedAtSeconds !== null, $stage->endedAtSeconds !== null]
                    : [$stage->name, $stage->startedAtSeconds !== null, $stage->endedAtSeconds !== null]
            ), array_values(array_filter($last->stages, static fn(StageProgress $stage): bool => $stage->name === StageName::write || $stage->name === StageName::commit))),
        );
        static::assertCount(60, $spy->loadedRowsToArray());
    }

    public function test_a_shuffled_sort_is_one_sort_entry_of_the_parent_step(): void
    {
        $recording = new RecordingHeartbeat();

        $report = data_frame(Launchers::listenedConfig($this->cacheDir, $recording))
            ->read(from_floe($this->cacheDir->suffix('/*.floe')))
            ->sortBy(ref('id'))
            ->run(analyze());

        $sorts = StageEntries::named($recording->pulses(), StageName::sort);
        $counts = array_map(static fn(array $entries): int => $entries[0]->count, $sorts);
        $sorted = $counts;
        sort($sorted);
        $last = $recording->pulses()[count($recording->pulses()) - 1] ?? throw new LogicException('the run beat');
        $lastSorts = $sorts[count($sorts) - 1] ?? [];

        static::assertNotSame([], $report->statistics()->processes->workers);
        static::assertCount(1, $lastSorts);
        static::assertNotNull($lastSorts[0]->id);
        static::assertSame(
            [$lastSorts[0]->id],
            array_values(array_unique(array_map(static fn(array $entries): ?int => $entries[0]->id, $sorts))),
        );
        static::assertSame($sorted, $counts);
        static::assertSame($last->rowsRead, $lastSorts[0]->count);
    }

    public function test_a_parallel_read_is_one_read_entry_with_the_parent_id_and_its_location_in_pipeline_order(): void
    {
        $recording = new RecordingHeartbeat();
        $source = $this->cacheDir->suffix('/*.floe');

        $report = data_frame(Launchers::listenedConfig($this->cacheDir, $recording))
            ->read(from_floe($source))
            ->sortBy(ref('id'))
            ->run(analyze());

        $reads = StageEntries::named($recording->pulses(), StageName::read);
        $counts = array_map(static fn(array $entries): int => $entries[0]->count, $reads);
        $sorted = $counts;
        sort($sorted);
        $last = $recording->pulses()[count($recording->pulses()) - 1] ?? throw new LogicException('the run beat');
        $lastReads = StageEntries::named([$last], StageName::read)[0] ?? [];

        static::assertNotSame([], $report->statistics()->processes->workers);
        static::assertCount(1, $lastReads);
        static::assertNotNull($lastReads[0]->id);
        // floe estimates its rows, so the read has no total
        static::assertSame([$source->location(), null, 60], [
            $lastReads[0]->subject,
            $lastReads[0]->total,
            $lastReads[0]->count,
        ]);
        static::assertSame(
            [StageName::read, StageName::sort],
            array_map(static fn(StageProgress $stage): StageName => $stage->name, $last->stages),
        );
        static::assertSame($sorted, $counts);
    }

    public function test_a_refused_launch_reads_into_the_planned_read_entry_once(): void
    {
        $recording = new RecordingHeartbeat();

        $report = data_frame(
            config_builder()
                ->launcher(
                    new ProcessLauncher(
                        new Capacity(slots: 2, splitBytes: 200, thresholdBytes: 8 << 20),
                        exchangeRoot: $this->cacheDir,
                    ),
                )
                ->clock(new SteppingClock())
                ->heartbeat($recording, everySeconds: 1)
                ->build(),
        )
            ->read(from_floe($this->cacheDir->suffix('/*.floe')))
            ->run(analyze());

        $last = $recording->pulses()[count($recording->pulses()) - 1] ?? throw new LogicException('the run beat');

        static::assertSame([], $report->statistics()->processes->workers);
        static::assertSame(60, $last->rowsRead);
        static::assertSame(
            [[StageName::read, 60, null]],
            array_map(static fn(StageProgress $stage): array => [
                $stage->name,
                $stage->count,
                $stage->total,
            ], $last->stages),
        );
    }

    public function test_a_shuffled_sort_stays_open_while_its_second_wave_works_and_ends_before_the_commit(): void
    {
        $recording = new RecordingHeartbeat();

        data_frame(Launchers::listenedConfig($this->cacheDir, $recording))
            ->read(from_floe($this->cacheDir->suffix('/*.floe')))
            ->sortBy(ref('id'))
            ->write(to_floe($this->cacheDir->suffix('/out/part-{part}.floe'))->saveMode(overwrite()))
            ->run();

        $last = $recording->pulses()[count($recording->pulses()) - 1] ?? throw new LogicException('the run beat');
        $ended = [];

        foreach ($last->stages as $stage) {
            $ended[$stage->name->value] = [$stage->startedAtSeconds, $stage->endedAtSeconds];
        }

        static::assertGreaterThan($ended[StageName::read->value][1] ?? null, $ended[StageName::sort->value][1] ?? null);
        static::assertLessThanOrEqual(
            $ended[StageName::commit->value][0] ?? null,
            $ended[StageName::sort->value][1] ?? null,
        );
    }

    public function test_a_parallel_group_by_ends_after_its_read_and_no_later_than_the_commit_starts(): void
    {
        $recording = new RecordingHeartbeat();

        data_frame(Launchers::listenedConfig($this->cacheDir, $recording))
            ->read(from_floe($this->cacheDir->suffix('/*.floe')))
            ->groupBy(ref('id'))
            ->aggregate(count_agg(ref('id')))
            ->write(to_floe($this->cacheDir->suffix('/out/part-{part}.floe'))->saveMode(overwrite()))
            ->run();

        $last = $recording->pulses()[count($recording->pulses()) - 1] ?? throw new LogicException('the run beat');
        $ended = [];

        foreach ($last->stages as $stage) {
            $ended[$stage->name->value] = [$stage->startedAtSeconds, $stage->endedAtSeconds];
        }

        static::assertGreaterThan(
            $ended[StageName::read->value][1] ?? null,
            $ended[StageName::group_by->value][1] ?? null,
        );
        static::assertLessThanOrEqual(
            $ended[StageName::commit->value][0] ?? null,
            $ended[StageName::group_by->value][1] ?? null,
        );
    }

    public function test_a_join_each_after_a_parallel_read_ends_its_join_entry_in_the_parent(): void
    {
        $recording = new RecordingHeartbeat();

        $report = data_frame(Launchers::listenedConfig($this->cacheDir, $recording))
            ->read(from_floe($this->cacheDir->suffix('/*.floe')))
            ->joinEach(
                new class(from_array([['id' => 1]])) implements ExtractorFactory {
                    public function __construct(
                        public readonly Extractor $extractor,
                    ) {}

                    public function from(Rows $rows): Extractor
                    {
                        return $this->extractor;
                    }
                },
                join_on(['id' => 'id']),
            )
            ->run(analyze());

        $joins = StageEntries::named([$recording->pulses()[count($recording->pulses()) - 1]], StageName::join)[0] ?? [];

        static::assertNotSame([], $report->statistics()->processes->workers);
        static::assertCount(1, $joins);
        static::assertNotNull($joins[0]->id);
        static::assertNotNull($joins[0]->endedAtSeconds);
    }

    public function test_an_abandoned_parallel_read_ends_its_read_entry(): void
    {
        $run = StageEntries::startedRun(new SteppingClock(), everySeconds: 1);
        $extractor = from_floe($this->cacheDir->suffix('/*.floe'));
        $rows = Launchers::launched(new ParallelRead(
            new OutOfOrderLauncher(new Capacity(slots: 2, splitBytes: 200, thresholdBytes: 1)),
            DescribedSpyStorage::over($this->cacheDir->suffix('/buckets'), 7),
        )->rows(
            $extractor,
            flow_context($run->config),
            new Criteria(),
            LaunchCutMother::readOnly($extractor),
            read: $run->throttle->stage(StageName::read),
        ));
        $rows->current();

        unset($rows);
        $run->throttle->beatNow();

        $reads = StageEntries::named([
            $run->recording->pulses()[count($run->recording->pulses()) - 1],
        ], StageName::read);
        static::assertCount(1, $reads[0] ?? []);
        static::assertNotNull(($reads[0][0] ?? null)?->endedAtSeconds);
    }

    public function test_a_parallel_write_commits_in_the_place_the_planner_gave_it(): void
    {
        $recording = new RecordingHeartbeat();

        data_frame(Launchers::listenedConfig($this->cacheDir, $recording))
            ->read(from_floe($this->cacheDir->suffix('/*.floe')))
            ->write(to_floe($this->cacheDir->suffix('/out/a/part-{part}.floe'))->saveMode(overwrite()))
            ->sortBy(ref('id'))
            ->write(to_floe($this->cacheDir->suffix('/out/b/part-{part}.floe'))->saveMode(overwrite()))
            ->run();

        $last = $recording->pulses()[count($recording->pulses()) - 1] ?? throw new LogicException('the run beat');

        static::assertSame(
            [
                [StageName::read, $this->cacheDir->suffix('/*.floe')->location()],
                [StageName::write, $this->cacheDir->suffix('/out/a/')->location()],
                [StageName::commit, $this->cacheDir->suffix('/out/a/')->location()],
                [StageName::sort, null],
                [StageName::write, $this->cacheDir->suffix('/out/b/')->location()],
                [StageName::commit, $this->cacheDir->suffix('/out/b/')->location()],
            ],
            array_map(static fn(StageProgress $stage): array => [$stage->name, $stage->subject], $last->stages),
        );
    }

    public function test_both_waves_of_a_shuffle_report_to_the_heartbeat_on_the_configured_clock(): void
    {
        $clock = new SteppingClock();
        $run = StageEntries::startedRun($clock, 1.0);
        $extractor = from_floe($this->cacheDir->suffix('/*.floe'));
        $context = flow_context($run->config);
        $launcher = new OutOfOrderLauncher(new Capacity(slots: 2, splitBytes: 200, thresholdBytes: 1));

        $windowed = RowsStorageContext::rows(Launchers::launched(new ParallelRead(
            $launcher,
            new FilesystemRowsStorage(
                native_local_filesystem(),
                $this->cacheDir->suffix('/buckets/'),
                new PhpBackend(),
            ),
        )->rows(
            $extractor,
            $context,
            new Criteria(),
            LaunchCut::of(
                PhysicalPlanMother::of(
                    data_frame($run->config)
                        ->read($extractor)
                        ->withColumn('rn', row_number()->over(window()->partitionBy(ref('id'))->orderBy(ref('id')))),
                ),
                $context,
            ) ?? throw new LogicException('a read with a partitioned window cuts'),
            new VoidProgress(),
        )));
        ($run->config->heartbeat() ?? throw new LogicException('a heartbeat is configured'))->beatNow();

        static::assertCount(60, $windowed);
        static::assertCount(2, $launcher->reports);

        // each wave folds on the configured clock: a second a read makes the next fold due, a system clock would not be
        foreach ($launcher->reports as $wave => $reports) {
            $exchange = $launcher->exchanges[$wave] ?? throw new LogicException('every launch has its exchange');
            $readsBefore = $exchange->reportReads;
            $reports->foldWhenDue();
            static::assertSame($readsBefore + 1, $exchange->reportReads);
        }
        static::assertSame(60, $run->recording->pulses()[count($run->recording->pulses()) - 1]->rowsRead);
        static::assertContains(
            StageName::window,
            array_merge(...array_map(static fn(Pulse $pulse): array => array_map(
                static fn(StageProgress $stage): StageName => $stage->name,
                $pulse->stages,
            ), $run->recording->pulses())),
        );
    }

    public function test_an_abandoned_broadcast_side_leaves_the_rows_read_equal_to_the_source_rows(): void
    {
        $recording = new RecordingHeartbeat();
        $report = data_frame(
            config_builder()
                ->clock(new SteppingClock())
                ->heartbeat($recording, everySeconds: 1)
                ->join(hash_join()->broadcastLimit(Unit::fromBytes(1)))
                ->launcher(
                    new ProcessLauncher(
                        new Capacity(slots: 4, splitBytes: 200, thresholdBytes: 1),
                        exchangeRoot: $this->cacheDir,
                    ),
                )
                ->build(),
        )
            ->read(from_floe($this->cacheDir->suffix('/*.floe')))
            ->join(
                data_frame()->read(from_floe($this->cacheDir->suffix('/*.floe')))->rename('id', 'rid'),
                join_on(['id' => 'rid'], 'r_'),
            )
            ->run(analyze()->withSourceStatistics());

        $sourceRows = array_sum(array_map(
            static fn(SourceStatistics $source): int => $source->rows,
            $report->sources() ?? [],
        ));

        static::assertSame(120, $sourceRows);
        static::assertSame($sourceRows, $recording->pulses()[count($recording->pulses()) - 1]->rowsRead);
    }

    public function test_an_abandoned_broadcast_side_leaves_each_read_entry_at_the_rows_of_its_source(): void
    {
        $recording = new RecordingHeartbeat();
        data_frame(
            config_builder()
                ->clock(new SteppingClock())
                ->heartbeat($recording, everySeconds: 1)
                ->join(hash_join()->broadcastLimit(Unit::fromBytes(1)))
                ->launcher(
                    new ProcessLauncher(
                        new Capacity(slots: 4, splitBytes: 200, thresholdBytes: 1),
                        exchangeRoot: $this->cacheDir,
                    ),
                )
                ->build(),
        )
            ->read(from_floe($this->cacheDir->suffix('/*.floe')))
            ->join(
                data_frame()->read(from_floe($this->cacheDir->suffix('/*.floe')))->rename('id', 'rid'),
                join_on(['id' => 'rid'], 'r_'),
            )
            ->run();

        $last = $recording->pulses()[count($recording->pulses()) - 1] ?? throw new LogicException('the run beat');

        static::assertSame(120, $last->rowsRead);
        static::assertSame(
            [[60, true], [60, true]],
            array_map(
                static fn(StageProgress $stage): array => [$stage->count, $stage->endedAtSeconds !== null],
                StageEntries::named([$last], StageName::read)[0] ?? [],
            ),
        );
    }

    public function test_a_fitting_broadcast_side_of_a_refused_launch_leaves_the_rows_read_equal_to_the_source_rows(): void
    {
        $recording = new RecordingHeartbeat();
        $report = data_frame(
            config_builder()
                ->clock(new SteppingClock())
                ->heartbeat($recording, everySeconds: 1)
                ->launcher(
                    new ProcessLauncher(
                        new Capacity(slots: 4, splitBytes: 200, thresholdBytes: 8 << 20),
                        exchangeRoot: $this->cacheDir,
                    ),
                )
                ->build(),
        )
            ->read(from_floe($this->cacheDir->suffix('/*.floe')))
            ->join(
                data_frame()->read(from_floe($this->cacheDir->suffix('/*.floe')))->rename('id', 'rid'),
                join_on(['id' => 'rid'], 'r_'),
            )
            ->run(analyze()->withSourceStatistics());

        $sourceRows = array_sum(array_map(
            static fn(SourceStatistics $source): int => $source->rows,
            $report->sources() ?? [],
        ));

        static::assertSame([], $report->statistics()->processes->workers);
        static::assertSame(120, $sourceRows);
        static::assertSame($sourceRows, $recording->pulses()[count($recording->pulses()) - 1]->rowsRead);
    }

    public function test_an_analyze_with_schema_hands_the_rows_back_and_still_writes_parts(): void
    {
        $launcher = new ProcessLauncher(
            new Capacity(slots: 2, splitBytes: 200, thresholdBytes: 1),
            exchangeRoot: $this->cacheDir,
        );
        $frame = static fn(Path $out, ?Launcher $launcher): DataFrame => data_frame(
            $launcher === null ? config_builder() : config_builder()->launcher($launcher),
        )
            ->read(from_floe($out->parentDirectory()->suffix('/*.floe')))
            ->write(to_floe($out->suffix('/part-{part}.floe')));

        $serial = $frame($this->cacheDir->suffix('/serial'), null)->run(analyze()->withSchema());
        $parallel = $frame($this->cacheDir->suffix('/parallel'), $launcher)->run(analyze()->withSchema());

        // the rows cross for the schema; the loader still writes its parts in the workers
        static::assertEquals($serial->schema()?->normalize(), $parallel->schema()?->normalize());
        static::assertSame(60, $parallel->statistics()->totalRows());
        static::assertSame(
            ExtractedRows::of(from_floe($this->cacheDir->suffix('/serial/part-00000.floe')))->toArray(),
            ExtractedRows::of(from_floe($this->cacheDir->suffix('/parallel/part-*.floe')))->toArray(),
        );
    }

    public function test_ignore_drops_the_loader_and_still_runs_the_other_steps(): void
    {
        native_local_filesystem()
            ->writeTo($this->cacheDir->suffix('/parallel/part-00003.floe'))
            ->append('old')
            ->close();
        $extractor = from_floe($this->cacheDir->suffix('/*.floe'));

        static::assertCount(
            15,
            RowsStorageContext::rows(Launchers::launched(new ParallelRead(
                new OutOfOrderLauncher(new Capacity(slots: 2, splitBytes: 200, thresholdBytes: 1)),
                DescribedSpyStorage::over($this->cacheDir->suffix('/buckets'), 7),
            )->rows(
                $extractor,
                flow_context(),
                new Criteria(),
                LaunchCutMother::of(
                    $extractor,
                    new ScalarFunctionFilterTransformer(ref('id')->greaterThan(lit(15))),
                    to_floe($this->cacheDir->suffix('/parallel/part-{part}.floe'))->saveMode(SaveMode::Ignore),
                ),
                new VoidProgress(),
            ))),
        );
        static::assertSame(['part-00003.floe'], WrittenFiles::under($this->cacheDir->suffix('/parallel')));
        static::assertSame([], WrittenFiles::temporaryOutputs($this->cacheDir));
    }
}
