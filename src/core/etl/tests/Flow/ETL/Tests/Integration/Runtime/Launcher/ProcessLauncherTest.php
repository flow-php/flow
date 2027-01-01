<?php

declare(strict_types=1);

namespace Flow\ETL\Tests\Integration\Runtime\Launcher;

use Flow\ETL\Foundation\Clock\FakeClock;
use Flow\ETL\Foundation\Exception\InvalidArgumentException;
use Flow\ETL\Foundation\Exception\RuntimeException;
use Flow\ETL\Foundation\StageName;
use Flow\ETL\Foundation\StageProgress;
use Flow\ETL\Foundation\VoidProgress;
use Flow\ETL\IO\Extractor\Criteria;
use Flow\ETL\Runtime\ErrorHandler\IgnoreError;
use Flow\ETL\Runtime\Exchange\SodiumCipher;
use Flow\ETL\Runtime\Executor\Executor;
use Flow\ETL\Runtime\Heartbeat\Pulse;
use Flow\ETL\Runtime\Launcher\Capacity;
use Flow\ETL\Runtime\Launcher\ProcessLauncher;
use Flow\ETL\Runtime\Launcher\WorkerReports;
use Flow\ETL\Runtime\Task\Result;
use Flow\ETL\Runtime\Task\Task;
use Flow\ETL\Runtime\Worker\WorkerCommandLine;
use Flow\ETL\Runtime\Worker\WorkerContext;
use Flow\ETL\Tests\Context\CountedWorkers;
use Flow\ETL\Tests\Context\FloeFilesContext;
use Flow\ETL\Tests\Context\LauncherContract;
use Flow\ETL\Tests\Context\Launchers;
use Flow\ETL\Tests\Context\MemoryTelemetryContext;
use Flow\ETL\Tests\Context\RowsStorageContext;
use Flow\ETL\Tests\Context\StageEntries;
use Flow\ETL\Tests\Double\DescribedSniffer;
use Flow\ETL\Tests\Double\EchoTask;
use Flow\ETL\Tests\Double\ExitingTask;
use Flow\ETL\Tests\Double\FailingHeartbeat;
use Flow\ETL\Tests\Double\FailingTask;
use Flow\ETL\Tests\Double\NotDescribable;
use Flow\ETL\Tests\Double\ReaderSwappedExtractor;
use Flow\ETL\Tests\Double\RecordingErrorHandler;
use Flow\ETL\Tests\Double\RecordingHeartbeat;
use Flow\ETL\Tests\Double\RecordingProgress;
use Flow\ETL\Tests\Double\RecordingTask;
use Flow\ETL\Tests\Double\ReportingTask;
use Flow\ETL\Tests\Double\RequiringErrorHandler;
use Flow\ETL\Tests\Double\SecretTask;
use Flow\ETL\Tests\Double\SleepingTask;
use Flow\ETL\Tests\Double\SteppingClock;
use Flow\ETL\Tests\Double\WorkerRuntimeTask;
use Flow\ETL\Tests\FlowIntegrationTestCase;
use Flow\ETL\Tests\Mother\PhysicalPlanMother;
use Flow\ETL\Tests\Mother\PipelinesMother;
use Flow\ETL\Values\Column\PhpBackend;
use LogicException;
use PHPUnit\Framework\Attributes\TestWith;
use Throwable;

use function array_diff;
use function array_filter;
use function array_map;
use function array_unique;
use function array_values;
use function count;
use function date_default_timezone_get;
use function explode;
use function file_get_contents;
use function Flow\ETL\DSL\config_builder;
use function Flow\ETL\DSL\flow_context;
use function Flow\ETL\DSL\int_schema;
use function Flow\ETL\DSL\schema;
use function Flow\Filesystem\DSL\native_local_filesystem;
use function Flow\Floe\DSL\from_floe;
use function Flow\Floe\DSL\to_floe;
use function Flow\Types\DSL\type_float;
use function getenv;
use function glob;
use function implode;
use function ini_get;
use function iterator_to_array;
use function proc_close;
use function proc_open;
use function range;
use function sort;
use function str_contains;
use function stream_get_contents;
use function trim;
use function usleep;
use function usort;

use const PHP_BINARY;

final class ProcessLauncherTest extends FlowIntegrationTestCase
{
    public function test_passing_and_failing_tasks_come_back_as_results(): void
    {
        $results = LauncherContract::results(
            Launchers::process($this->cacheDir, 2),
            [Task::of(new EchoTask('a'), 0), Task::of(new FailingTask(), 1), Task::of(new EchoTask('c'), 2)],
            2,
            3,
        );
        usort($results, static fn(Result $a, Result $b): int => $a->index <=> $b->index);

        static::assertSame([0, 1, 2], array_map(static fn(Result $r): int => $r->index, $results));
        static::assertSame('a', $results[0]->message['value']);
        static::assertSame(1, $results[1]->status);
        static::assertStringContainsString('RuntimeException: boom', $results[1]->output);
        static::assertSame('c', $results[2]->message['value']);
        static::assertSame([], Launchers::runDirectories($this->cacheDir->path()));
    }

    public function test_interleaved_launches_both_drain(): void
    {
        $observed = LauncherContract::interleaved(
            Launchers::process($this->cacheDir, 2),
            LauncherContract::echoes('a', 3),
        );
        sort($observed['first']);
        sort($observed['second']);

        static::assertSame([0, 1, 2], $observed['first']);
        static::assertSame([0, 1, 2], $observed['second']);
        static::assertSame([], Launchers::runDirectories($this->cacheDir->path()));
    }

    public function test_an_abandoned_launch_leaves_no_process_and_no_run_directory(): void
    {
        $workers = CountedWorkers::in($this->cacheDir->path());

        LauncherContract::abandoned(Launchers::process($this->cacheDir, 2, $workers->command));

        static::assertSame([], Launchers::runDirectories($this->cacheDir->path()));
        static::assertCount(2, $workers->started());
    }

    public function test_a_launch_at_full_concurrency_spawns_no_extra_worker(): void
    {
        $workers = CountedWorkers::in($this->cacheDir->path());
        $tasks = [];

        foreach (range(0, 5) as $index) {
            $tasks[] = Task::of(new SleepingTask(50), $index);
        }

        static::assertCount(6, LauncherContract::results(
            Launchers::process($this->cacheDir, 2, $workers->command),
            $tasks,
            2,
            6,
        ));
        static::assertCount(2, $workers->started());
    }

    public function test_a_crashed_worker_fails_its_task_with_its_stderr_and_the_other_tasks_still_complete(): void
    {
        $results = LauncherContract::results(
            Launchers::process($this->cacheDir, 2),
            [Task::of(new ExitingTask(), 0), Task::of(new EchoTask('b'), 1), Task::of(new EchoTask('c'), 2)],
            2,
            3,
        );
        usort($results, static fn(Result $a, Result $b): int => $a->index <=> $b->index);

        static::assertSame(3, $results[0]->status);
        static::assertStringContainsString('worker gave up', $results[0]->output);
        static::assertSame('b', $results[1]->message['value']);
        static::assertSame('c', $results[2]->message['value']);
    }

    public function test_every_task_is_handled_exactly_once_by_four_racing_workers(): void
    {
        $log = $this->cacheDir->path() . '/handled.log';
        $tasks = [Task::of(new RecordingTask($log, 0), 0)];

        for ($i = 1; $i < 300; $i++) {
            $tasks[] = Task::of(new RecordingTask($log, $i), $i);
        }

        $results = LauncherContract::results(Launchers::process($this->cacheDir, 4), $tasks, 4, 300);
        $handled = array_map(
            static fn(string $line): int => (int) $line,
            array_filter(
                explode("\n", (string) file_get_contents($log)),
                static fn(string $line): bool => $line !== '',
            ),
        );
        sort($handled);

        static::assertCount(300, $results);
        static::assertSame(range(0, 299), $handled);
    }

    public function test_a_worker_that_cannot_start_fails_the_launch_instead_of_being_respawned(): void
    {
        $launcher = Launchers::process(
            $this->cacheDir,
            2,
            new WorkerCommandLine([PHP_BINARY], $this->cacheDir->path() . '/missing-worker.php'),
        );

        try {
            LauncherContract::results($launcher, LauncherContract::echoes('a', 2), 2, 2);
            static::fail('expected the launch to fail');
        } catch (RuntimeException $e) {
            static::assertStringContainsString('holding no task', $e->getMessage());
            static::assertStringContainsString('Could not open input file', $e->getMessage());
        }

        static::assertSame([], Launchers::runDirectories($this->cacheDir->path()));
    }

    public function test_a_recycled_worker_is_replaced_and_no_argv_carries_the_key(): void
    {
        $workers = CountedWorkers::in($this->cacheDir->path());

        $results = LauncherContract::results(
            new ProcessLauncher(new Capacity(slots: 2), $workers->command, $this->cacheDir, maxTasksPerWorker: 1),
            LauncherContract::echoes('a', 4),
            2,
            4,
        );

        static::assertCount(4, $results);
        static::assertCount(4, $workers->started());
        static::assertCount(
            4,
            array_unique(array_map(static fn(Result $r): int => (int) $r->message['pid'], $results)),
        );
        static::assertFalse(str_contains(implode("\n", $workers->started()), 'FLOW_EXCHANGE_KEY'));
        static::assertFalse(getenv(SodiumCipher::ENVIRONMENT));
    }

    /**
     * @param int<1, max> $window
     */
    #[TestWith([1])]
    #[TestWith([2])]
    public function test_at_most_a_window_of_tasks_is_in_flight(int $window): void
    {
        $tasks = [Task::of(new SleepingTask(30), 0)];

        foreach (range(1, $window) as $index) {
            $tasks[] = Task::of(new SleepingTask(1), $index);
        }

        $results = LauncherContract::results(Launchers::process($this->cacheDir, 2), $tasks, 2, $window);

        foreach ($results as $result) {
            static::assertGreaterThanOrEqual(
                $result->index + 1 - $window,
                count(array_filter(
                    $results,
                    static fn(Result $other): bool => (
                        type_float()->assert($other->message['finished']) <= type_float()->assert(
                            $result->message['started'],
                        )
                    ),
                )),
            );
        }
    }

    public function test_a_launch_runs_no_more_workers_than_its_concurrency(): void
    {
        $workers = CountedWorkers::in($this->cacheDir->path());
        $tasks = [];

        foreach (range(0, 5) as $index) {
            $tasks[] = Task::of(new SleepingTask(10), $index);
        }

        static::assertCount(6, LauncherContract::results(
            Launchers::process($this->cacheDir, 4, $workers->command),
            $tasks,
            2,
            6,
        ));
        static::assertCount(2, $workers->started());
    }

    public function test_slots_are_shared_across_live_launches(): void
    {
        $workers = CountedWorkers::in($this->cacheDir->path());

        $observed = LauncherContract::interleaved(Launchers::process($this->cacheDir, 2, $workers->command), [
            Task::of(new SleepingTask(50), 0),
            Task::of(new SleepingTask(50), 1),
            Task::of(new SleepingTask(50), 2),
        ]);

        static::assertCount(3, $observed['first']);
        static::assertCount(3, $observed['second']);
        static::assertLessThanOrEqual(2, $workers->peakAlive());
    }

    public function test_a_secret_task_runs_because_the_exchange_is_always_ciphered(): void
    {
        static::assertSame(
            7,
            LauncherContract::results(
                Launchers::process($this->cacheDir, 1),
                [Task::of(new SecretTask('hunter2'), 0)],
                1,
                1,
            )[0]->message['length'],
        );
    }

    public function test_a_worker_runs_with_php_n_the_parents_settings_and_what_the_tasks_declare(): void
    {
        /** @var array<int, resource> $pipes */
        $pipes = [];
        $process = proc_open([PHP_BINARY, '-n', '-m'], [1 => ['pipe', 'w']], $pipes);
        static::assertNotFalse($process);
        $modules = (string) stream_get_contents($pipes[1]);
        proc_close($process);
        $compiledIn = array_map(trim(...), explode("\n", explode('[Zend Modules]', $modules)[0]));

        $results = LauncherContract::results(
            Launchers::process($this->cacheDir, 1),
            [Task::of(new WorkerRuntimeTask(settings: ['default_socket_timeout' => '301']), 0)],
            1,
            1,
        );
        /** @var list<string> $loaded */
        $loaded = $results[0]->message['loaded'];

        static::assertSame(
            [],
            array_values(array_diff($loaded, $compiledIn, WorkerCommandLine::locate()?->required([]) ?? [])),
        );
        static::assertSame(extension_loaded('sodium'), in_array('sodium', $loaded, true));
        static::assertSame(date_default_timezone_get(), $results[0]->message['timezone']);
        static::assertSame(ini_get('post_max_size'), $results[0]->message['post_max_size']);
        static::assertSame('301', $results[0]->message['default_socket_timeout']);
    }

    public function test_every_worker_of_a_launch_runs_on_the_launch_context(): void
    {
        $results = iterator_to_array(
            Launchers::process($this->cacheDir, 2)->launch(
                [Task::of(new WorkerRuntimeTask(), 0), Task::of(new WorkerRuntimeTask(), 1)],
                new WorkerContext(new PhpBackend(), new IgnoreError()),
                2,
                2,
                new WorkerReports(),
            ),
            false,
        );

        static::assertCount(2, $results);

        foreach ($results as $result) {
            static::assertSame(PhpBackend::class, $result->message['backend']);
            static::assertSame(IgnoreError::class, $result->message['error_handler']);
        }
    }

    public function test_a_worker_takes_the_slots_of_its_launcher_as_its_memory_share(): void
    {
        static::assertSame(
            3,
            LauncherContract::results(
                Launchers::process($this->cacheDir, 3),
                [Task::of(new WorkerRuntimeTask(), 0)],
                1,
                1,
            )[0]->message['memory_share'],
        );
    }

    public function test_tasks_declaring_different_values_for_one_setting_are_refused_before_a_worker_starts(): void
    {
        $workers = CountedWorkers::in($this->cacheDir->path());

        try {
            LauncherContract::results(
                Launchers::process($this->cacheDir, 2, $workers->command),
                [
                    Task::of(new WorkerRuntimeTask(settings: ['precision' => '17']), 0),
                    Task::of(new WorkerRuntimeTask(settings: ['precision' => '14']), 1),
                ],
                2,
                2,
            );
            static::fail('expected the launch to be refused');
        } catch (InvalidArgumentException $e) {
            static::assertStringContainsString('declares the worker setting "precision" as "17"', $e->getMessage());
        }

        static::assertSame([], $workers->started());
        static::assertSame([], Launchers::runDirectories($this->cacheDir->path()));
    }

    public function test_the_parent_progress_folds_the_reports_of_its_workers(): void
    {
        [$sort, $sortId] = StageEntries::startedRun()->opened(StageName::sort);
        $progress = new RecordingProgress();
        $progress->everySeconds = 1.0;

        iterator_to_array(
            Launchers::process($this->cacheDir, 2)->launch(
                [
                    Task::of(new ReportingTask(StageName::sort, 5, 0, $sort), 0),
                    Task::of(new ReportingTask(StageName::sort, 5, 0, $sort), 1),
                    Task::of(new ReportingTask(StageName::sort, 5, 300, $sort), 2),
                    Task::of(new ReportingTask(StageName::sort, 5, 300, $sort), 3),
                ],
                WorkerContext::readOnly($progress),
                2,
                4,
                Launchers::reports($progress, new SteppingClock()),
            ),
            false,
        );

        $whileRunning = array_values(array_filter(
            $progress->reports,
            static fn(array $report): bool => $report[0] >= 10 && $report[2] > 0,
        ));
        $last = $progress->ended[0] ?? [];
        // one part per worker: the parent's throttle adds them up by id
        $byId = /** @param list<StageProgress> $stages */ static function (array $stages): array {
            $sums = [];

            foreach ($stages as $stage) {
                $sums[(int) $stage->id] = [$stage->name, $stage->id, ($sums[(int) $stage->id][2] ?? 0) + $stage->count];
            }

            return array_values($sums);
        };

        static::assertSame([0, [], 0, 0], $progress->reports[0] ?? null);
        static::assertNotSame([], $whileRunning, 'no report showed the rows of finished tasks while workers lived');
        static::assertSame([[StageName::sort, $sortId, $whileRunning[0][0]]], $byId($whileRunning[0][1]));
        static::assertSame([
            20,
            [
                [StageName::sort, $sortId, 20],
            ],
            0,
        ], [
            $last[0] ?? null,
            $byId($last[1] ?? []),
            $last[2] ?? null,
        ]);
        static::assertGreaterThan(0, $last[3] ?? 0);
        static::assertCount(1, $progress->ended);
        static::assertGreaterThan(count($progress->reports), $progress->reportedCalls);
        static::assertSame([], $progress->advanced);
    }

    public function test_a_clock_that_never_moves_reads_the_worker_reports_only_at_the_start_and_the_end(): void
    {
        [$sort, $sortId] = StageEntries::startedRun()->opened(StageName::sort);
        $progress = new RecordingProgress();
        $progress->everySeconds = 1.0;

        iterator_to_array(
            Launchers::process($this->cacheDir, 2)->launch(
                [
                    Task::of(new ReportingTask(StageName::sort, 5, 0, $sort), 0),
                    Task::of(new ReportingTask(StageName::sort, 5, 0, $sort), 1),
                ],
                WorkerContext::readOnly($progress),
                2,
                2,
                Launchers::reports($progress, new FakeClock()),
            ),
            false,
        );

        // one part per worker: the parent's throttle adds them up by id
        $byId = /** @param list<StageProgress> $stages */ static function (array $stages): array {
            $sums = [];

            foreach ($stages as $stage) {
                $sums[(int) $stage->id] = [$stage->name, $stage->id, ($sums[(int) $stage->id][2] ?? 0) + $stage->count];
            }

            return array_values($sums);
        };
        static::assertSame([[0, [], 0, 0]], $progress->reports);
        static::assertSame([
            10,
            [
                [StageName::sort, $sortId, 10],
            ],
            0,
        ], [
            $progress->ended[0][0] ?? null,
            $byId($progress->ended[0][1] ?? []),
            $progress->ended[0][2] ?? null,
        ]);
    }

    public function test_the_reports_of_finished_workers_are_folded_while_ready_results_are_consumed(): void
    {
        [$sort] = StageEntries::startedRun()->opened(StageName::sort);
        $progress = new RecordingProgress();
        $progress->everySeconds = 1.0;
        $launch = Launchers::process($this->cacheDir, 4)->launch(
            [
                Task::of(new ReportingTask(StageName::sort, 5, 0, $sort), 0),
                Task::of(new ReportingTask(StageName::sort, 5, 300, $sort), 1),
                Task::of(new ReportingTask(StageName::sort, 5, 300, $sort), 2),
                Task::of(new ReportingTask(StageName::sort, 5, 300, $sort), 3),
            ],
            WorkerContext::readOnly($progress),
            4,
            4,
            Launchers::reports($progress, new SteppingClock()),
        );
        $launch->current();
        // a parent that takes a while over the first result finds every other result ready at once
        usleep(1_500_000);
        $launch->next();

        while ($launch->valid()) {
            $launch->next();
        }

        static::assertSame(20, ($progress->reports[count($progress->reports) - 1] ?? [0])[0]);
    }

    public function test_a_launch_abandoned_after_its_first_result_leaves_no_open_entry_once_the_run_completed(): void
    {
        $run = StageEntries::startedRun();
        [$sort] = $run->opened(StageName::sort);
        $launchProgress = $run->throttle->stage(StageName::parallel);
        $launch = Launchers::process($this->cacheDir, 2)->launch(
            [
                Task::of(new ReportingTask(StageName::sort, 5, 0, $sort), 0),
                Task::of(new ReportingTask(StageName::sort, 5, 2_000, $sort), 1),
                Task::of(new ReportingTask(StageName::sort, 5, 2_000, $sort), 2),
                Task::of(new ReportingTask(StageName::sort, 5, 2_000, $sort), 3),
            ],
            WorkerContext::readOnly($launchProgress),
            2,
            4,
            Launchers::reports($launchProgress, new SteppingClock()),
        );
        $launch->current();
        $sort->done();

        unset($launch);
        $run->throttle->completed();

        $sorts = StageEntries::named([
            $run->recording->pulses()[count($run->recording->pulses()) - 1],
        ], StageName::sort)[0] ?? [];

        static::assertCount(1, $sorts);
        static::assertNotNull($sorts[0]->endedAtSeconds);
        // the rows the workers counted before they were stopped: one finished task at least, never more than all four
        static::assertGreaterThanOrEqual(5, $sorts[0]->count);
        static::assertLessThanOrEqual(20, $sorts[0]->count);
    }

    public function test_a_clock_a_second_further_on_every_turn_reads_the_worker_reports_while_they_run(): void
    {
        $progress = new RecordingProgress();
        $progress->everySeconds = 1.0;

        iterator_to_array(
            Launchers::process($this->cacheDir, 2)->launch(
                [
                    Task::of(new ReportingTask(StageName::sort, 5), 0),
                    Task::of(new ReportingTask(StageName::sort, 5), 1),
                    Task::of(new ReportingTask(StageName::sort, 5, 300), 2),
                    Task::of(new ReportingTask(StageName::sort, 5, 300), 3),
                ],
                WorkerContext::readOnly($progress),
                2,
                4,
                Launchers::reports($progress, new SteppingClock()),
            ),
            false,
        );

        static::assertNotSame([], array_filter($progress->reports, static fn(array $report): bool => $report[2] > 0));
    }

    public function test_an_abandoned_launch_never_throws_its_heartbeat_failure_and_the_next_beat_does(): void
    {
        $clock = new FakeClock();
        $heartbeat = new FailingHeartbeat();
        $throttle = config_builder()
            ->clock($clock)
            ->heartbeat($heartbeat, everySeconds: 1)
            ->build()
            ->heartbeat() ?? throw new LogicException('a heartbeat is configured');
        // a listened launch: a fold or a beat in the unwind path would show
        $launchProgress = $throttle->stage(StageName::parallel);
        $launch = Launchers::process($this->cacheDir, 2)->launch(
            LauncherContract::echoes('a', 3),
            WorkerContext::readOnly($launchProgress),
            2,
            3,
            Launchers::reports($launchProgress, $clock),
        );
        $launch->current();
        $clock->modify('+1 second');

        unset($launch);

        static::assertSame(0, $heartbeat->beats);
        static::assertSame([], Launchers::runDirectories($this->cacheDir->path()));

        $clock->modify('+1 second');
        $this->expectExceptionMessageIsOrContains('heartbeat failed');

        $throttle->beatWhenDue();
    }

    public function test_a_launch_unwound_by_an_exception_keeps_that_exception_when_its_heartbeat_fails(): void
    {
        $clock = new FakeClock();
        $heartbeat = new FailingHeartbeat();
        $throttle = config_builder()
            ->clock($clock)
            ->heartbeat($heartbeat, everySeconds: 1)
            ->build()
            ->heartbeat() ?? throw new LogicException('a heartbeat is configured');
        // a listened launch: a fold or a beat in the unwind path would show
        $launchProgress = $throttle->stage(StageName::parallel);

        try {
            foreach (Launchers::process($this->cacheDir, 2)->launch(
                LauncherContract::echoes('a', 3),
                WorkerContext::readOnly($launchProgress),
                2,
                3,
                Launchers::reports($launchProgress, $clock),
            ) as $_) {
                $clock->modify('+1 second');

                throw new LogicException('original');
            }
        } catch (LogicException $e) {
            static::assertSame(['original', null], [$e->getMessage(), $e->getPrevious()]);
        }

        static::assertSame(0, $heartbeat->beats);
        static::assertSame([], Launchers::runDirectories($this->cacheDir->path()));
    }

    public function test_a_stop_heartbeat_thrown_inside_the_launch_leaves_no_worker_and_no_run_directory_while_caught(): void
    {
        $ignoreArgs = ini_set('zend.exception_ignore_args', '0');
        $clock = new FakeClock();
        $throttle = config_builder()
            ->clock($clock)
            ->heartbeat(new FailingHeartbeat(), everySeconds: 1)
            ->build()
            ->heartbeat() ?? throw new LogicException('a heartbeat is configured');
        $launchProgress = $throttle->stage(StageName::parallel);
        $launch = Launchers::process($this->cacheDir, 2)->launch(
            [
                Task::of(new EchoTask('a'), 0),
                Task::of(new SleepingTask(5_000), 1),
                Task::of(new SleepingTask(5_000), 2),
            ],
            WorkerContext::readOnly($launchProgress),
            2,
            3,
            Launchers::reports($launchProgress, $clock),
        );

        try {
            $launch->current();
            $clock->modify('+1 second');
            $launch->next();
            static::fail('expected the stop heartbeat to throw');
        } catch (Throwable $e) {
            static::assertSame('heartbeat failed', $e->getMessage());
            static::assertSame([], Launchers::runDirectories($this->cacheDir->path()));
            static::assertSame([], Launchers::workersUnder($this->cacheDir->path()));
        } finally {
            ini_set('zend.exception_ignore_args', (string) $ignoreArgs);
        }
    }

    public function test_an_abandoned_launch_ends_its_progress_once_and_reports_nothing_after_it(): void
    {
        $progress = new RecordingProgress();
        // listened, on a clock that makes every fold due: a fold in the unwind path would report once more
        $progress->everySeconds = 1.0;
        $launch = Launchers::process($this->cacheDir, 2)->launch(
            LauncherContract::echoes('a', 3),
            WorkerContext::readOnly($progress),
            2,
            3,
            Launchers::reports($progress, new SteppingClock()),
        );
        $launch->current();
        $reportedBeforeTheEnd = $progress->reportedCalls;

        unset($launch);

        static::assertCount(1, $progress->ended);
        static::assertSame($reportedBeforeTheEnd, $progress->reportedCalls);
    }

    public function test_a_worker_that_stalls_after_reporting_rows_lets_idle_seconds_grow_until_it_progresses(): void
    {
        $clock = new SteppingClock();
        $recording = new RecordingHeartbeat();
        $heartbeat = config_builder()
            ->clock($clock)
            ->heartbeat($recording, everySeconds: 1)
            ->build()
            ->heartbeat() ?? throw new LogicException('a heartbeat is configured');

        $launchProgress = $heartbeat->stage(StageName::parallel);
        iterator_to_array(
            Launchers::process($this->cacheDir, 1)->launch(
                [
                    Task::of(new ReportingTask(StageName::sort, 5), 0),
                    Task::of(new SleepingTask(150), 1),
                    Task::of(new ReportingTask(StageName::sort, 5), 2),
                ],
                WorkerContext::readOnly($launchProgress),
                1,
                3,
                Launchers::reports($launchProgress, $clock),
            ),
            false,
        );

        $stalledAfterFive = array_values(array_filter(
            $recording->pulses(),
            static fn(Pulse $pulse): bool => $pulse->rowsRead === 5,
        ));
        $longestStall = $stalledAfterFive[count($stalledAfterFive) - 1] ?? null;
        $progressedToTen =
            array_values(array_filter(
                $recording->pulses(),
                static fn(Pulse $pulse): bool => $pulse->rowsRead === 10,
            ))[0] ?? null;

        static::assertSame(0.0, ($stalledAfterFive[0] ?? null)?->idleSeconds);
        static::assertGreaterThan(10, $longestStall?->idleSeconds);
        static::assertLessThan($longestStall?->elapsedSeconds, $longestStall?->idleSeconds);
        static::assertSame(0.0, $progressedToTen?->idleSeconds);
    }

    public function test_a_handler_without_a_description_never_reaches_a_launch(): void
    {
        $this->expectException(InvalidArgumentException::class);

        Task::of(new NotDescribable(), 0);
    }

    public function test_the_settings_the_launch_context_declares_reach_the_worker(): void
    {
        $results = iterator_to_array(
            Launchers::process($this->cacheDir, 1)->launch(
                [Task::of(new WorkerRuntimeTask(), 0)],
                new WorkerContext(
                    new PhpBackend(),
                    new RequiringErrorHandler(settings: ['default_socket_timeout' => '303']),
                ),
                1,
                1,
                new WorkerReports(),
            ),
            false,
        );

        static::assertSame('303', $results[0]->message['default_socket_timeout'] ?? null);
    }

    public function test_an_extension_the_launch_context_declares_is_required_of_the_worker(): void
    {
        $this->expectException(RuntimeException::class);
        $this->expectExceptionMessageIsOrContains('extension flow_missing_extension is required by this launch');

        iterator_to_array(Launchers::process($this->cacheDir, 1)->launch(
            [Task::of(new EchoTask('a'), 0)],
            new WorkerContext(new PhpBackend(), new RequiringErrorHandler(['flow_missing_extension'])),
            1,
            1,
            new WorkerReports(),
        ));
    }

    public function test_a_launch_context_that_does_not_describe_is_refused_before_a_worker_starts(): void
    {
        $workers = CountedWorkers::in($this->cacheDir->path());

        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessageIsOrContains(
            'The launch context cannot be described, so it cannot reach a worker',
        );

        try {
            iterator_to_array(Launchers::process($this->cacheDir, 1, $workers->command)->launch(
                [Task::of(new EchoTask('a'), 0)],
                new WorkerContext(new PhpBackend(), new RecordingErrorHandler()),
                1,
                1,
                new WorkerReports(),
            ));
        } finally {
            static::assertSame([], $workers->started());
        }
    }

    public function test_an_empty_launch_is_refused(): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessageIsOrContains('A launch needs at least one task');

        // @mago-expect analysis:invalid-argument
        iterator_to_array(Launchers::process($this->cacheDir, 1)->launch(
            [],
            WorkerContext::readOnly(),
            1,
            1,
            new WorkerReports(),
        ));
    }

    public function test_read_over_a_floe_source_equals_the_serial_read_and_leaves_no_bucket(): void
    {
        foreach (['a', 'b', 'c'] as $name) {
            FloeFilesContext::writeSections(native_local_filesystem(), $this->cacheDir->uri() . "/{$name}.floe", 2, 25);
        }

        $extractor = from_floe($this->cacheDir->suffix('/*.floe'));
        $launcher = new ProcessLauncher(
            new Capacity(slots: 2, splitBytes: 256, thresholdBytes: 1),
            exchangeRoot: $this->cacheDir,
        );

        $parallel = [];

        foreach (Launchers::launched($launcher->read(
            PipelinesMother::plan([], $extractor),
            $extractor,
            new Criteria(),
            flow_context(),
        )?->rows) as $rows) {
            foreach ($rows->toArray() as $row) {
                $parallel[] = $row;
            }
        }

        $serial = RowsStorageContext::rows($extractor->extract(flow_context()->backend(), new Criteria()));

        static::assertSame($serial, $parallel);
        static::assertCount(150, $parallel);
        static::assertSame([], Launchers::runDirectories($this->cacheDir->path()));
        static::assertSame([], glob($this->cacheDir->path() . '/flow-php-launch/flow-php-rows/*') ?: []);
    }

    public function test_sniff_through_workers_equals_the_serial_samples(): void
    {
        $sniffer = new DescribedSniffer(['id', 'name'], [
            [['id' => 1, 'name' => 'a']],
            [['id' => 2, 'name' => 'b'], ['id' => 3, 'name' => 'c']],
        ]);

        static::assertEquals(
            [$sniffer->sniff(0, null, new VoidProgress()), $sniffer->sniff(1, null, new VoidProgress())],
            Launchers::process($this->cacheDir, 2)->sniff($sniffer, 2, new VoidProgress()),
        );
        static::assertSame([], Launchers::runDirectories($this->cacheDir->path()));
    }

    public function test_a_read_whose_rejects_cannot_be_routed_from_a_task_stays_here_and_logs_why(): void
    {
        $telemetry = new MemoryTelemetryContext();
        $floe = from_floe($this->cacheDir->suffix('/orders.floe'))->withSchema(schema(int_schema('id')));
        $orders = new ReaderSwappedExtractor(
            $floe,
            $floe->reader()->withCorruptedRecords(to_floe($this->cacheDir->suffix('/rejects.floe'))),
        );

        static::assertNull(Launchers::process($this->cacheDir, 2)->read(
            PhysicalPlanMother::reading($orders),
            $orders,
            new Criteria(),
            $telemetry->flowContext,
        ));

        $logged = $telemetry->logs->entriesContaining('Parallel read stays in this process: reject loader');

        static::assertCount(1, $logged);
        static::assertSame('single-file destination', $logged[0]->record->attributes->get('reason'));
        static::assertSame([], Launchers::runDirectories($this->cacheDir->path()));
    }

    public function test_a_plan_without_a_planned_read_stays_serial_and_its_read_still_shows_in_the_pulse(): void
    {
        foreach (['a', 'b', 'c'] as $name) {
            FloeFilesContext::writeSections(native_local_filesystem(), $this->cacheDir->uri() . "/{$name}.floe", 2, 25);
        }

        $extractor = from_floe($this->cacheDir->suffix('/*.floe'));
        $plan = PipelinesMother::planWithoutReadStage([], $extractor);
        $run = StageEntries::startedRun();
        $context = flow_context($run->config);

        static::assertNull(new ProcessLauncher(
            new Capacity(slots: 2, splitBytes: 256, thresholdBytes: 1),
            exchangeRoot: $this->cacheDir,
        )->read($plan, $extractor, new Criteria(), $context));

        iterator_to_array(new Executor()->executePipeline($plan->root(), $context), false);
        $run->throttle->beatNow();

        static::assertSame(
            [[StageName::read, 150]],
            array_map(
                static fn(StageProgress $stage): array => [$stage->name, $stage->count],
                StageEntries::named([
                    $run->recording->pulses()[count($run->recording->pulses()) - 1],
                ], StageName::read)[0] ?? [],
            ),
        );
        static::assertSame([], Launchers::runDirectories($this->cacheDir->path()));
    }
}
