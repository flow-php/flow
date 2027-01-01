<?php

declare(strict_types=1);

namespace Flow\ETL\Tests\Unit\Runtime;

use Flow\ETL\Foundation\Clock\FakeClock;
use Flow\ETL\Foundation\Exception\CorruptedRecordException;
use Flow\ETL\Foundation\Exception\InvalidLogicException;
use Flow\ETL\Foundation\Exception\RemoteStepException;
use Flow\ETL\Foundation\Hash\HashAlgorithm;
use Flow\ETL\Foundation\ProgressUnit;
use Flow\ETL\Foundation\StageName;
use Flow\ETL\Foundation\StageProgress;
use Flow\ETL\Foundation\VoidProgress;
use Flow\ETL\IO\Extractor\Criteria;
use Flow\ETL\IO\Extractor\File\FileSplit;
use Flow\ETL\IO\Extractor\Signal;
use Flow\ETL\Kernels\Sort\RunIndex;
use Flow\ETL\Planning\Physical\PipelineSteps;
use Flow\ETL\Runtime\ErrorHandler\IgnoreError;
use Flow\ETL\Runtime\Executor\RunCounts;
use Flow\ETL\Runtime\Executor\WholeOutputHasher;
use Flow\ETL\Runtime\FlowContext;
use Flow\ETL\Runtime\Heartbeat\Pulse;
use Flow\ETL\Runtime\Launcher\Capacity;
use Flow\ETL\Runtime\Metrics\Hash;
use Flow\ETL\Runtime\Read\SideRead;
use Flow\ETL\Runtime\Sniff\SniffTask;
use Flow\ETL\Runtime\Task\DigestedCount;
use Flow\ETL\Runtime\Task\HandBack;
use Flow\ETL\Runtime\Task\HashedInputs;
use Flow\ETL\Runtime\Task\HashPartition;
use Flow\ETL\Runtime\Task\PartitionedRows;
use Flow\ETL\Runtime\Task\Result;
use Flow\ETL\Runtime\Task\SortedRun;
use Flow\ETL\Runtime\Task\SortedRunIndex;
use Flow\ETL\Runtime\Task\Task;
use Flow\ETL\Runtime\Task\TaskCounts;
use Flow\ETL\Runtime\TaskSet;
use Flow\ETL\Runtime\Worker\ExchangeHeartbeat;
use Flow\ETL\Runtime\Worker\WorkerContext;
use Flow\ETL\Storage\MemoryRowsStorage;
use Flow\ETL\Tests\Context\MemoryTelemetryContext;
use Flow\ETL\Tests\Context\RowsStorageContext;
use Flow\ETL\Tests\Context\StageEntries;
use Flow\ETL\Tests\Double\DescribedSniffer;
use Flow\ETL\Tests\Double\EchoTask;
use Flow\ETL\Tests\Double\FixedSplitsExtractor;
use Flow\ETL\Tests\Double\OutOfOrderLauncher;
use Flow\ETL\Tests\Double\RecordingProgress;
use Flow\ETL\Tests\Double\ScriptedLauncher;
use Flow\ETL\Tests\Double\SteppingClock;
use Flow\ETL\Values\Column\PhpBackend;
use Flow\ETL\Values\Memory\Unit;
use Flow\ETL\Values\Rows;
use Flow\Telemetry\Logger\LogEntry;
use Flow\Telemetry\Tracer\Span;
use Generator;
use LogicException;
use PHPUnit\Framework\Attributes\TestWith;
use PHPUnit\Framework\TestCase;

use function array_map;
use function array_values;
use function Flow\ETL\DSL\array_to_rows;
use function Flow\ETL\DSL\config_builder;
use function Flow\ETL\DSL\flow_context;
use function Flow\ETL\DSL\int_schema;
use function Flow\ETL\DSL\ref;
use function Flow\ETL\DSL\refs;
use function Flow\ETL\DSL\schema;
use function Flow\ETL\DSL\telemetry_options;
use function Flow\Filesystem\DSL\path;
use function Flow\Floe\DSL\from_floe;
use function iterator_to_array;
use function range;

final class TaskSetTest extends TestCase
{
    /**
     * @param list<int> $ids
     */
    public static function rows(array $ids): Rows
    {
        return array_to_rows(array_map(static fn(int $id): array => ['id' => $id], $ids), schema(int_schema('id')));
    }

    /**
     * @param int<0, max> $rows
     * @param array<string, mixed> $written
     * @param null|array{class: string, output: string} $failure
     */
    public static function answer(
        int $index,
        int $rows,
        bool $complete = true,
        array $written = [],
        ?array $failure = null,
        int $pid = 101,
        int $peakBytes = 1024,
        bool $limitReached = false,
    ): Result {
        return new Result(
            $index,
            0,
            '',
            [
                'counts' => new TaskCounts($rows, $complete, $rows, $limitReached)->normalize(),
                'written' => $written,
                'read_failure' => $failure,
            ],
            $pid,
            $peakBytes,
        );
    }

    /**
     * @param iterable<int, Result> $results
     * @param int<1, max> $tasks
     */
    public static function set(iterable $results, int $tasks): TaskSet
    {
        return TaskSet::launch(
            new ScriptedLauncher(new Capacity(slots: 2), $results),
            WorkerContext::readOnly(),
            array_map(static fn(int $index): Task => Task::of(new EchoTask('split'), $index), range(0, $tasks - 1)),
            2,
            'split',
        );
    }

    public static function side(): SideRead
    {
        $reader = from_floe(path('file:///in.floe'))->withSchema(schema(int_schema('id')))->reader();

        return new SideRead(
            new FixedSplitsExtractor($reader, [new FileSplit(path('file:///in.floe'), 0, null)]),
            $reader,
            new Criteria(),
            new PipelineSteps(),
            new VoidProgress(),
        );
    }

    public static function ignoring(): FlowContext
    {
        return flow_context()->withErrorHandler(new IgnoreError());
    }

    /**
     * @param list<string> $buckets
     */
    public static function storage(array $buckets): MemoryRowsStorage
    {
        $storage = new MemoryRowsStorage();

        foreach ($buckets as $index => $bucket) {
            $storage->append($bucket, self::rows([$index + 1]));
            $storage->close($bucket);
        }

        return $storage;
    }

    public static function threeBatches(): MemoryRowsStorage
    {
        $storage = new MemoryRowsStorage();
        $storage->append('read-r-0', self::rows([1]));
        $storage->append('read-r-0', self::rows([2]));
        $storage->append('read-r-0', self::rows([3]));
        $storage->close('read-r-0');

        return $storage;
    }

    public function test_the_progress_and_the_clock_of_the_set_reach_its_launch(): void
    {
        $progress = new RecordingProgress();
        $progress->everySeconds = 1.0;
        // a second each read: every fold is due, where a system clock would wait a whole second
        $clock = new SteppingClock();
        $launcher = new ScriptedLauncher(
            new Capacity(slots: 2),
            [self::answer(0, 1), self::answer(1, 1)],
            [
                [2, [new StageProgress(7, StageName::sort, ProgressUnit::rows, null, 2, null, 0.0, null)], 10, 20],
                [4, [new StageProgress(7, StageName::sort, ProgressUnit::rows, null, 4, null, 0.0, null)], 10, 20],
            ],
        );

        iterator_to_array(
            TaskSet::launch(
                $launcher,
                WorkerContext::readOnly($progress),
                [Task::of(new EchoTask('split'), 0), Task::of(new EchoTask('split'), 1)],
                2,
                'split',
                $progress,
                $clock,
            )->results(),
            false,
        );

        static::assertSame(
            [
                [
                    2,
                    StageEntries::fields([new StageProgress(
                        7,
                        StageName::sort,
                        ProgressUnit::rows,
                        null,
                        2,
                        null,
                        0.0,
                        null,
                    )]),
                    10,
                    20,
                ],
                [
                    4,
                    StageEntries::fields([new StageProgress(
                        7,
                        StageName::sort,
                        ProgressUnit::rows,
                        null,
                        4,
                        null,
                        0.0,
                        null,
                    )]),
                    10,
                    20,
                ],
            ],
            array_map(static fn(array $report): array => [
                $report[0],
                StageEntries::fields($report[1]),
                $report[2],
                $report[3],
            ], $progress->reports),
        );
        static::assertSame(2, $clock->reads);
    }

    public function test_an_abandoned_set_ends_the_progress_of_its_launch_once(): void
    {
        $inference = StageEntries::startedRun()->throttle->stage(StageName::infer);
        $progress = new RecordingProgress();
        $progress->everySeconds = 1.0;
        $results = TaskSet::launch(
            new OutOfOrderLauncher(new Capacity(slots: 1)),
            WorkerContext::readOnly($progress),
            [
                Task::of(new SniffTask(new DescribedSniffer(['id'], [[['id' => 1]]]), $inference), 0),
                Task::of(new SniffTask(new DescribedSniffer(['id'], [[['id' => 2]]]), $inference), 1),
            ],
            1,
            'sniff',
            $progress,
        )->results();
        $results->current();

        unset($results);

        static::assertSame(
            [[0, [[StageName::infer, 1, true]], 0]],
            array_map(static fn(array $ended): array => [
                $ended[0],
                array_map(static fn(StageProgress $stage): array => [
                    $stage->name,
                    $stage->count,
                    $stage->endedAtSeconds !== null,
                ], $ended[1]),
                $ended[2],
            ], $progress->ended),
        );
    }

    public function test_no_task_stays_serial(): void
    {
        static::assertNull(TaskSet::of(
            new ScriptedLauncher(new Capacity(slots: 2), []),
            WorkerContext::readOnly(),
            [],
            10,
            'split',
        ));
    }

    public function test_fewer_than_two_workers_stay_serial(): void
    {
        $tasks = [Task::of(new EchoTask('a'), 0), Task::of(new EchoTask('b'), 1)];

        static::assertNull(TaskSet::of(
            new ScriptedLauncher(new Capacity(slots: 1), []),
            WorkerContext::readOnly(),
            $tasks,
            10,
            'split',
        ));
        static::assertNull(TaskSet::of(
            new ScriptedLauncher(new Capacity(slots: 2, thresholdBytes: 10), []),
            WorkerContext::readOnly(),
            $tasks,
            10,
            'split',
        ));
        static::assertSame(
            2,
            TaskSet::of(
                new ScriptedLauncher(new Capacity(slots: 2, thresholdBytes: 1), []),
                WorkerContext::readOnly(),
                $tasks,
                10,
                'split',
            )?->workers(),
        );
    }

    public function test_a_reversed_completion_is_re_yielded_in_task_order(): void
    {
        static::assertSame(
            [0, 1, 2],
            array_map(
                static fn(Result $result): int => $result->index,
                iterator_to_array(
                    self::set([
                        new Result(2, 0, '', [], 101, 1024),
                        new Result(1, 0, '', [], 101, 1024),
                        new Result(0, 0, '', [], 101, 1024),
                    ], 3)->results(),
                    false,
                ),
            ),
        );
    }

    public function test_a_result_is_yielded_as_soon_as_its_predecessors_arrived(): void
    {
        $yielded = [];
        $completion = (
            /** @return Generator<int, Result> */ static function () use (&$yielded): Generator {
                yield new Result(0, 0, '', [], 101, 1024);
                $yielded[] = 'after 0';
                yield new Result(2, 0, '', [], 101, 1024);
                $yielded[] = 'after 2';
                yield new Result(1, 0, '', [], 101, 1024);
            }
        )();

        foreach (self::set($completion, 3)->results() as $result) {
            $yielded[] = $result->index;
        }

        static::assertSame([0, 'after 0', 'after 2', 1, 2], $yielded);
    }

    public function test_a_failed_result_throws_at_its_position_labelled_by_the_stage(): void
    {
        $seen = [];

        try {
            foreach (self::set([
                new Result(1, 0, '', [], 101, 1024),
                new Result(0, 3, 'crashed', [], 101, 1024),
            ], 2)->results() as $result) {
                $seen[] = $result->index;
            }
            static::fail('expected RemoteStepException');
        } catch (RemoteStepException $e) {
            static::assertSame(
                "Split 0 failed in a shipped step:\nTask 0 failed with status 3:\ncrashed",
                $e->getMessage(),
            );
            static::assertNull($e->remoteClass());
        }

        static::assertSame([], $seen);
    }

    public function test_a_task_that_threw_fails_with_what_it_wrote_and_its_class(): void
    {
        $this->expectException(RemoteStepException::class);
        $this->expectExceptionMessageIsOrContains("Split 0 failed in a shipped step:\nLogicException: boom\n#0 trace");

        try {
            iterator_to_array(
                self::set([new Result(
                    0,
                    1,
                    "LogicException: boom\n#0 trace",
                    [],
                    101,
                    1024,
                    LogicException::class,
                )], 2)->results(),
            );
        } catch (RemoteStepException $e) {
            static::assertSame(LogicException::class, $e->remoteClass());

            throw $e;
        }
    }

    public function test_handed_back_rows_are_yielded_in_task_order_and_their_buckets_removed(): void
    {
        $storage = new MemoryRowsStorage();
        $storage->append('read-r-0', self::rows([1, 2]));
        $storage->close('read-r-0');
        $storage->append('read-r-1', self::rows([3]));
        $storage->close('read-r-1');
        $counts = new RunCounts();
        $set = self::set([self::answer(1, 1), self::answer(0, 2)], 2);

        static::assertSame(
            [['id' => 1], ['id' => 2], ['id' => 3]],
            RowsStorageContext::rows($set->rows(
                [],
                [[0 => new HandBack('read-r-0'), 1 => new HandBack('read-r-1')]],
                [self::side()],
                $storage,
                flow_context(),
                $counts,
            )),
        );
        static::assertSame([0, 1], $set->tasks());
        static::assertFalse($set->stopped());
        static::assertSame([0 => [], 1 => []], $set->written(0));
        static::assertSame(3, $counts->statistics()[0]->rows);
        static::assertTrue($counts->statistics()[0]->complete);
        static::assertSame([], RowsStorageContext::rows($storage->get('read-r-0')));
    }

    public function test_the_buckets_a_consumed_task_read_are_removed(): void
    {
        $storage = new MemoryRowsStorage();
        $storage->append('in-0', self::rows([1, 2]));
        $storage->close('in-0');
        $storage->append('in-1', self::rows([3]));
        $storage->close('in-1');

        iterator_to_array(
            self::set([self::answer(0, 2), self::answer(1, 1)], 2)->rows(
                [0 => new HashedInputs([['in-0']], [2])],
                [[0 => new HandBack(null), 1 => new HandBack(null)]],
                [],
                $storage,
                flow_context(),
            ),
            false,
        );

        static::assertSame([], RowsStorageContext::rows($storage->get('in-0')));
        static::assertSame([['id' => 3]], RowsStorageContext::rows($storage->get('in-1')));
    }

    public function test_each_consumed_task_reports_its_rows_and_limit_to_telemetry(): void
    {
        $telemetry = new MemoryTelemetryContext(telemetry_options(trace_transformations: true));
        $set = self::set([self::answer(0, 2), self::answer(1, 1, limitReached: true)], 2);

        iterator_to_array(
            $set->rows(
                [],
                [[0 => new HandBack(null), 1 => new HandBack(null)]],
                [self::side()],
                new MemoryRowsStorage(),
                $telemetry->flowContext,
            ),
            false,
        );
        $telemetry->telemetry->flush();

        static::assertSame(
            [
                ['split 0', 2, 2],
                ['split 1', 1, 1],
            ],
            array_map(static fn(Span $span): array => [
                $span->name(),
                $span->attributes()['source_rows'] ?? null,
                $span->attributes()['output_rows'] ?? null,
            ], array_values($telemetry->spans->endedSpans())),
        );
        static::assertSame(
            [['split' => 1]],
            array_map(
                static fn(LogEntry $entry): array => $entry->record->attributes->all(),
                $telemetry->logs->entriesContaining('Limit reached'),
            ),
        );
    }

    public function test_a_failed_task_is_logged_once_as_a_pipeline_error(): void
    {
        $telemetry = new MemoryTelemetryContext();

        try {
            iterator_to_array(
                self::set([self::answer(0, 2), new Result(1, 3, 'crashed', [], 101, 1024)], 2)->rows(
                    [],
                    [[0 => new HandBack(null), 1 => new HandBack(null)]],
                    [],
                    new MemoryRowsStorage(),
                    $telemetry->flowContext,
                ),
                false,
            );
            static::fail('expected RemoteStepException');
        } catch (RemoteStepException) {
        }

        $telemetry->telemetry->flush();

        static::assertCount(1, $telemetry->logs->entriesContaining('Error during ETL pipeline execution.'));
    }

    public function test_a_refused_corrupted_record_is_logged_once_as_a_pipeline_error(): void
    {
        $telemetry = new MemoryTelemetryContext();
        $corrupted = new CorruptedRecordException('file:///a.csv', 4, 2, 'not an integer', 'x');

        try {
            iterator_to_array(
                self::set([self::answer(0, 2), Result::failed(1, $corrupted, 101, 1024)], 2)->rows(
                    [],
                    [[0 => new HandBack(null), 1 => new HandBack(null)]],
                    [],
                    new MemoryRowsStorage(),
                    $telemetry->flowContext,
                ),
                false,
            );
            static::fail('expected CorruptedRecordException');
        } catch (CorruptedRecordException $refused) {
            static::assertSame($corrupted->getMessage(), $refused->getMessage());
        }

        $telemetry->telemetry->flush();

        static::assertCount(1, $telemetry->logs->entriesContaining('Error during ETL pipeline execution.'));
    }

    public function test_a_failure_thrown_in_by_the_consumer_is_rethrown_unchanged_and_not_logged(): void
    {
        $telemetry = new MemoryTelemetryContext();
        $failure = RemoteStepException::of(null, 'crashed', 'Parent step');
        $rows = self::set([self::answer(0, 2), self::answer(1, 1)], 2)->rows(
            [],
            [[0 => new HandBack(null), 1 => new HandBack(null)]],
            [],
            new MemoryRowsStorage(),
            $telemetry->flowContext,
        );
        $rows->current();

        try {
            $rows->throw($failure);
            static::fail('expected the thrown-in failure back');
        } catch (RemoteStepException $e) {
            static::assertSame($failure, $e);
        }

        $telemetry->telemetry->flush();

        static::assertSame([], $telemetry->logs->entriesContaining('Error during ETL pipeline execution.'));
    }

    public function test_each_worker_counts_its_largest_peak_in_the_order_it_first_answered(): void
    {
        $counts = new RunCounts();

        RowsStorageContext::rows(self::set([
            self::answer(0, 0, pid: 102, peakBytes: 20_000_000),
            self::answer(1, 0, pid: 101, peakBytes: 40_000_000),
            self::answer(2, 0, pid: 102, peakBytes: 30_000_000),
        ], 3)->rows(
            [],
            [[0 => new HandBack(null), 1 => new HandBack(null), 2 => new HandBack(null)]],
            [],
            new MemoryRowsStorage(),
            flow_context(),
            $counts,
        ));

        static::assertEquals(
            [Unit::fromBytes(30_000_000), Unit::fromBytes(40_000_000)],
            $counts->processes(Unit::fromMb(10))->workers,
        );
    }

    public function test_a_count_only_output_yields_the_count_as_an_empty_schema_batch(): void
    {
        $set = self::set([self::answer(0, 7)], 1);
        $batches = [];

        foreach ($set->rows([], [[0 => new HandBack(null)]], [], new MemoryRowsStorage(), flow_context()) as $batch) {
            $batches[] = $batch->count();
        }

        static::assertSame([7], $batches);
        static::assertSame([0], $set->tasks());
    }

    public function test_what_partitions_and_runs_wrote_is_kept_for_wave_two(): void
    {
        $partitioned = new PartitionedRows([0 => 2, 3 => 3]);
        $run = new SortedRunIndex(new RunIndex('range-r-1', [0], 4), 2);
        $set = self::set([
            self::answer(0, 5, written: $partitioned->normalize()),
            self::answer(1, 4, written: $run->normalize()),
        ], 2);

        static::assertSame(
            [],
            RowsStorageContext::rows($set->rows(
                [],
                [[
                    0 => new HashPartition(['id'], 'shuffle-r-0', 4),
                    1 => new SortedRun(refs(ref('id')), 'range-r', 3, 1),
                ]],
                [],
                new MemoryRowsStorage(),
                flow_context(),
            )),
        );
        static::assertEquals([0 => $partitioned->normalize(), 1 => $run->normalize()], $set->written(0));
        static::assertSame([], $set->written(1));
    }

    public function test_a_right_side_result_is_kept_on_side_one_from_its_own_split_index(): void
    {
        $left = new PartitionedRows([1 => 2]);
        $partitioned = new PartitionedRows([0 => 5]);
        $set = self::set([
            self::answer(1, 5, written: $partitioned->normalize()),
            self::answer(0, 2, written: $left->normalize()),
        ], 2);

        RowsStorageContext::rows($set->rows(
            [],
            [[0 => new HashPartition(['id'], 'shuffle-r-0', 4)], [0 => new HashPartition(['id'], 'shuffle-r-1', 4)]],
            [self::side(), self::side()],
            new MemoryRowsStorage(),
            flow_context(),
        ));

        static::assertEquals([0 => $partitioned->normalize()], $set->written(1));
        static::assertEquals([0 => $left->normalize()], $set->written(0));
        static::assertSame([0], $set->tasks());
    }

    public function test_a_result_of_a_task_without_an_output_is_refused(): void
    {
        $this->expectException(InvalidLogicException::class);
        $this->expectExceptionMessageIsOrContains('No output was sent for task 0');

        iterator_to_array(self::set([self::answer(0, 1)], 1)->rows(
            [],
            [[1 => new HandBack(null)]],
            [],
            new MemoryRowsStorage(),
            flow_context(),
        ));
    }

    public function test_an_ignored_read_failure_past_the_last_output_of_the_last_side_is_refused(): void
    {
        $this->expectException(InvalidLogicException::class);
        $this->expectExceptionMessageIsOrContains('No output was sent for task 1');

        iterator_to_array(self::set([self::answer(0, 1), self::answer(1, 0, false, failure: [
            'class' => 'RuntimeException',
            'output' => 'RuntimeException: disk gone',
        ])], 2)->rows([], [[0 => new HandBack('read-r-0')]], [self::side()], self::storage(['read-r-0']), self::ignoring()));
    }

    public function test_a_propagated_read_failure_stops_before_the_later_results(): void
    {
        $set = self::set([self::answer(0, 1), self::answer(1, 0, false, failure: [
            'class' => 'RuntimeException',
            'output' => 'RuntimeException: disk gone',
        ]), self::answer(2, 1)], 3);
        $yielded = [];

        try {
            foreach ($set->rows(
                [],
                [[
                    0 => new HandBack('read-r-0'),
                    1 => new HandBack('read-r-1'),
                    2 => new HandBack('read-r-2'),
                ]],
                [self::side()],
                self::storage(['read-r-0', 'read-r-1', 'read-r-2']),
                flow_context(),
            ) as $batch) {
                $yielded[] = $batch->toArray();
            }

            static::fail('the read failure propagates');
        } catch (RemoteStepException $e) {
            static::assertSame("Split 1 failed in a shipped step:\nRuntimeException: disk gone", $e->getMessage());
        }

        static::assertSame([[['id' => 1]]], $yielded);
    }

    public function test_the_launch_window_is_twice_the_workers(): void
    {
        $launcher = new ScriptedLauncher(new Capacity(slots: 3), [self::answer(0, 1), self::answer(1, 1)]);

        iterator_to_array(
            TaskSet::launch(
                $launcher,
                WorkerContext::readOnly(),
                [Task::of(new EchoTask('split'), 0), Task::of(new EchoTask('split'), 1)],
                3,
                'split',
            )->results(),
        );

        static::assertSame(6, $launcher->window);
    }

    public function test_a_read_failure_of_a_task_without_a_side_is_refused(): void
    {
        $this->expectException(InvalidLogicException::class);
        $this->expectExceptionMessageIsOrContains('A read failure of task 0 belongs to no side');

        iterator_to_array(self::set([self::answer(0, 0, false, failure: [
            'class' => 'RuntimeException',
            'output' => 'RuntimeException: disk gone',
        ])], 1)->rows([], [[0 => new HandBack(null)]], [], new MemoryRowsStorage(), flow_context()));
    }

    public function test_a_propagated_read_failure_is_raised_after_the_earlier_results(): void
    {
        $set = self::set([self::answer(0, 1), self::answer(1, 0, false, failure: [
            'class' => 'RuntimeException',
            'output' => 'RuntimeException: disk gone',
        ])], 2);
        $yielded = [];

        try {
            foreach ($set->rows(
                [],
                [[0 => new HandBack('read-r-0'), 1 => new HandBack('read-r-1')]],
                [self::side()],
                self::storage(['read-r-0']),
                flow_context(),
            ) as $batch) {
                $yielded[] = $batch->count();
            }

            static::fail('the read failure propagates');
        } catch (RemoteStepException $e) {
            static::assertSame('RuntimeException', $e->remoteClass());
            static::assertSame("Split 1 failed in a shipped step:\nRuntimeException: disk gone", $e->getMessage());
        }

        static::assertSame([1], $yielded);
    }

    public function test_each_hashed_result_is_absorbed_once_with_its_output_rows(): void
    {
        $counts = new RunCounts(new WholeOutputHasher(HashAlgorithm::xxh128));
        $set = self::set([
            new Result(
                0,
                0,
                '',
                [
                    'counts' => new TaskCounts(2, true, 2, false)->normalize(),
                    'written' => [
                        'algorithm' => 'xxh128',
                        'total' => ['rows' => 2, 'value' => '00000000000000020000000000000001'],
                        'partitions' => [],
                    ],
                    'read_failure' => null,
                ],
                101,
                1024,
            ),
            new Result(
                1,
                0,
                '',
                [
                    'counts' => new TaskCounts(1, true, 1, false)->normalize(),
                    'written' => [
                        'algorithm' => 'xxh128',
                        'total' => ['rows' => 1, 'value' => '00000000000000040000000000000003'],
                        'partitions' => [],
                    ],
                    'read_failure' => null,
                ],
                101,
                1024,
            ),
        ], 2);

        foreach ($set->rows(
            [],
            [[
                0 => new DigestedCount(new WholeOutputHasher(HashAlgorithm::xxh128)),
                1 => new DigestedCount(new WholeOutputHasher(HashAlgorithm::xxh128)),
            ]],
            [],
            new MemoryRowsStorage(),
            flow_context(),
            $counts,
        ) as $batch) {
            $counts->hashOutput($batch, new PhpBackend());
        }

        static::assertEquals(new Hash(3, '00000000000000060000000000000004'), $counts->outputHash()?->total);
    }

    public function test_a_task_skipped_after_an_ended_source_is_not_absorbed(): void
    {
        $counts = new RunCounts(new WholeOutputHasher(HashAlgorithm::xxh128));
        $set = self::set([
            new Result(
                0,
                0,
                '',
                [
                    'counts' => new TaskCounts(1, false, 1, false)->normalize(),
                    'written' => [
                        'algorithm' => 'xxh128',
                        'total' => ['rows' => 1, 'value' => '00000000000000020000000000000001'],
                        'partitions' => [],
                    ],
                    'read_failure' => ['class' => 'RuntimeException', 'output' => 'RuntimeException: disk gone'],
                ],
                101,
                1024,
            ),
            new Result(
                1,
                0,
                '',
                [
                    'counts' => new TaskCounts(1, true, 1, false)->normalize(),
                    'written' => [
                        'algorithm' => 'xxh128',
                        'total' => ['rows' => 1, 'value' => '00000000000000040000000000000003'],
                        'partitions' => [],
                    ],
                    'read_failure' => null,
                ],
                101,
                1024,
            ),
        ], 2);

        foreach ($set->rows(
            [],
            [[
                0 => new DigestedCount(new WholeOutputHasher(HashAlgorithm::xxh128)),
                1 => new DigestedCount(new WholeOutputHasher(HashAlgorithm::xxh128)),
            ]],
            [self::side()],
            new MemoryRowsStorage(),
            self::ignoring(),
            $counts,
        ) as $batch) {
            $counts->hashOutput($batch, new PhpBackend());
        }

        static::assertEquals(new Hash(1, '00000000000000020000000000000001'), $counts->outputHash()?->total);
    }

    public function test_an_ended_source_keeps_what_the_split_produced_and_drops_the_later_splits(): void
    {
        $storage = self::storage(['read-r-0', 'read-r-1']);
        $counts = new RunCounts();
        $set = self::set([self::answer(0, 1, false, failure: [
            'class' => 'RuntimeException',
            'output' => 'RuntimeException: disk gone',
        ]), self::answer(1, 1)], 2);

        static::assertSame(
            [['id' => 1]],
            RowsStorageContext::rows($set->rows(
                [],
                [[0 => new HandBack('read-r-0'), 1 => new HandBack('read-r-1')]],
                [self::side()],
                $storage,
                self::ignoring(),
                $counts,
            )),
        );
        static::assertFalse($counts->statistics()[0]->complete);
        static::assertSame([0], $set->tasks());
        static::assertSame([['id' => 2]], RowsStorageContext::rows($storage->get('read-r-1')));
    }

    public function test_an_ended_side_drops_its_later_splits_and_the_other_side_still_reads(): void
    {
        $set = self::set([self::answer(0, 1, false, failure: [
            'class' => 'RuntimeException',
            'output' => 'RuntimeException: disk gone',
        ]), self::answer(1, 1), self::answer(2, 1)], 3);

        static::assertSame(
            [['id' => 1], ['id' => 3]],
            RowsStorageContext::rows($set->rows(
                [],
                [[0 => new HandBack('read-r-0'), 1 => new HandBack('read-r-1')], [0 => new HandBack('read-r-2')]],
                [self::side(), self::side()],
                self::storage(['read-r-0', 'read-r-1', 'read-r-2']),
                self::ignoring(),
                new RunCounts(),
            )),
        );
    }

    public function test_a_side_with_one_incomplete_task_does_not_complete_when_a_later_task_does(): void
    {
        $counts = new RunCounts();

        iterator_to_array(
            self::set([self::answer(0, 1, false), self::answer(1, 1)], 2)->rows(
                [],
                [[0 => new HandBack('read-r-0'), 1 => new HandBack('read-r-1')]],
                [self::side()],
                self::storage(['read-r-0', 'read-r-1']),
                flow_context(),
                $counts,
            ),
            false,
        );

        static::assertFalse($counts->statistics()[0]->complete);
    }

    public function test_a_stop_ends_the_consumption_as_a_completed_run(): void
    {
        $storage = self::storage(['read-r-0', 'read-r-1']);
        $counts = new RunCounts();
        $launcher = new ScriptedLauncher(new Capacity(slots: 2), [self::answer(0, 1), self::answer(1, 1)]);
        $set = TaskSet::launch(
            $launcher,
            WorkerContext::readOnly(),
            [Task::of(new EchoTask('split'), 0), Task::of(new EchoTask('split'), 1)],
            2,
            'split',
        );

        $consumption = $set->rows(
            [],
            [[0 => new HandBack('read-r-0'), 1 => new HandBack('read-r-1')]],
            [self::side()],
            $storage,
            flow_context(),
            $counts,
        );
        $first = $consumption->current();
        $consumption->send(Signal::STOP);

        static::assertSame([['id' => 1]], $first?->toArray());
        static::assertFalse($consumption->valid());
        static::assertTrue($set->stopped());
        static::assertTrue($launcher->destroyed);
        // a stopped read never closes, as RunCounts::count leaves a read the consumer stopped
        static::assertFalse($counts->statistics()[0]->complete);
        static::assertSame([0], $set->tasks());
        static::assertSame([['id' => 2]], RowsStorageContext::rows($storage->get('read-r-1')));
    }

    #[TestWith([true, false])]
    #[TestWith([false, true])]
    public function test_each_side_counts_into_its_own_read_and_completes_on_its_own(
        bool $leftComplete,
        bool $rightComplete,
    ): void {
        $storage = new MemoryRowsStorage();
        $storage->append('read-r-0', self::rows([1, 2]));
        $storage->close('read-r-0');
        $storage->append('read-r-1', self::rows([3]));
        $storage->close('read-r-1');
        $counts = new RunCounts();

        iterator_to_array(
            self::set([self::answer(0, 2, $leftComplete), self::answer(1, 3, $rightComplete)], 2)->rows(
                [],
                [[0 => new HandBack('read-r-0')], [0 => new HandBack('read-r-1')]],
                [self::side(), self::side()],
                $storage,
                flow_context(),
                $counts,
            ),
            false,
        );

        static::assertSame($leftComplete, $counts->statistics()[0]->complete);
        static::assertSame($rightComplete, $counts->statistics()[1]->complete);
        static::assertSame(2, $counts->statistics()[0]->rows);
        static::assertSame(3, $counts->statistics()[1]->rows);
    }

    public function test_a_set_nobody_listens_to_reads_no_clock_while_it_yields_batches(): void
    {
        $clock = new SteppingClock();
        $storage = self::threeBatches();

        $rows = RowsStorageContext::rows(TaskSet::launch(new ScriptedLauncher(new Capacity(slots: 2), [self::answer(
            0,
            3,
        )]), WorkerContext::readOnly(), [Task::of(new EchoTask('split'), 0)], 2, 'split', new RecordingProgress(), $clock)->rows([], [[0 => new HandBack('read-r-0')]], [self::side()], $storage, flow_context(config_builder()->clock($clock)->build())));

        static::assertCount(3, $rows);
        // neither the fold nor the parent's busy() reads a clock when no heartbeat listens
        static::assertSame(0, $clock->reads);
    }

    public function test_a_listened_set_reads_the_clock_once_per_batch_it_yields(): void
    {
        $clock = new SteppingClock();
        $progress = new RecordingProgress();
        $progress->everySeconds = 1.0;
        $storage = self::threeBatches();

        $rows = RowsStorageContext::rows(TaskSet::launch(new ScriptedLauncher(new Capacity(slots: 2), [self::answer(
            0,
            3,
        )]), WorkerContext::readOnly($progress), [Task::of(new EchoTask('split'), 0)], 2, 'split', $progress, $clock)->rows([], [[0 => new HandBack('read-r-0')]], [self::side()], $storage, flow_context()));

        static::assertCount(3, $rows);
        static::assertSame(3, $clock->reads);
    }

    public function test_worker_reports_reach_the_progress_while_the_parent_consumes_one_result(): void
    {
        $progress = new RecordingProgress();
        $progress->everySeconds = 1.0;
        $storage = self::threeBatches();
        $launcher = new ScriptedLauncher(new Capacity(slots: 2), [self::answer(0, 3)]);
        $consumption = TaskSet::launch(
            $launcher,
            WorkerContext::readOnly($progress),
            [Task::of(new EchoTask('split'), 0)],
            2,
            'split',
            $progress,
            new SteppingClock(),
        )->rows([], [[0 => new HandBack('read-r-0')]], [self::side()], $storage, flow_context());
        $consumption->current();

        // a worker that finished meanwhile reports while the parent still works through the first result
        new ExchangeHeartbeat($launcher->exchange, 1)->beat(
            new Pulse(
                2,
                2.0,
                30,
                [
                    new StageProgress(7, StageName::sort, ProgressUnit::rows, null, 30, null, 0.0, null),
                ],
                0,
                0,
                0.0,
            ),
        );
        $consumption->next();

        static::assertTrue($consumption->valid());
        static::assertSame(30, ($progress->reports[count($progress->reports) - 1] ?? [0])[0]);
    }

    public function test_the_parent_is_not_idle_while_it_consumes_rows_a_launch_handed_back(): void
    {
        $clock = new FakeClock();
        $run = StageEntries::startedRun($clock, 1.0);
        $launchProgress = $run->throttle->stage(StageName::parallel);
        $storage = self::threeBatches();
        $consumption = TaskSet::launch(new ScriptedLauncher(new Capacity(slots: 2), [self::answer(
            0,
            3,
        )]), WorkerContext::readOnly($launchProgress), [Task::of(new EchoTask('split'), 0)], 2, 'split', $launchProgress, $clock)->rows([], [[0 => new HandBack('read-r-0')]], [self::side()], $storage, flow_context($run->config));

        // the workers are done and report nothing: only the rows the parent takes say that it works
        foreach ($consumption as $_) {
            $clock->modify('+2 seconds');
        }

        $run->throttle->beatNow();

        static::assertLessThan(2.0, $run->recording->pulses()[count($run->recording->pulses()) - 1]->idleSeconds);
    }
}
