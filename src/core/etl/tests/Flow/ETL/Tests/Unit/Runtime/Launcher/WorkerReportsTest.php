<?php

declare(strict_types=1);

namespace Flow\ETL\Tests\Unit\Runtime\Launcher;

use Flow\ETL\Foundation\Clock\FakeClock;
use Flow\ETL\Foundation\ProgressUnit;
use Flow\ETL\Foundation\StageName;
use Flow\ETL\Foundation\StageProgress;
use Flow\ETL\Runtime\Heartbeat\Pulse;
use Flow\ETL\Runtime\Launcher\WorkerReports;
use Flow\ETL\Runtime\Worker\ExchangeHeartbeat;
use Flow\ETL\Tests\Context\StageEntries;
use Flow\ETL\Tests\Double\MemoryExchange;
use Flow\ETL\Tests\Double\RecordingProgress;
use Flow\ETL\Tests\Double\SteppingClock;
use Flow\ETL\Tests\Mother\PulseMother;
use Flow\ETL\Tests\Mother\StageProgressMother;
use LogicException;
use PHPUnit\Framework\TestCase;

use function array_filter;
use function array_map;
use function array_values;
use function count;
use function Flow\ETL\DSL\config_builder;
use function Flow\ETL\DSL\data_frame;
use function Flow\ETL\DSL\from_array;
use function range;

final class WorkerReportsTest extends TestCase
{
    public function test_before_any_report_the_launch_reports_no_stage(): void
    {
        $progress = new RecordingProgress();
        $reports = new WorkerReports($progress, new SteppingClock(), 0.25);

        $reports->watch(new MemoryExchange());
        $reports->live([1, 2]);
        $reports->foldWhenDue();

        static::assertSame([[0, [], 0, 0]], $progress->reports);
    }

    public function test_rows_add_up_over_every_worker_and_memory_over_the_live_ones(): void
    {
        $exchange = new MemoryExchange();
        $progress = new RecordingProgress();
        $reports = new WorkerReports($progress, new SteppingClock(), 0.25);
        new ExchangeHeartbeat($exchange, 1)->beat(PulseMother::of(100, memory: 1_000, peak: 5_000));
        new ExchangeHeartbeat($exchange, 2)->beat(PulseMother::of(30, memory: 200, peak: 9_000));

        $reports->watch($exchange);
        $reports->live([2]);
        $reports->foldWhenDue();

        static::assertSame([[130, [], 200, 9_000]], $progress->reports);
    }

    public function test_a_live_worker_that_never_reported_adds_nothing(): void
    {
        $exchange = new MemoryExchange();
        $progress = new RecordingProgress();
        $reports = new WorkerReports($progress, new SteppingClock(), 0.25);
        new ExchangeHeartbeat($exchange, 1)->beat(PulseMother::of(100, memory: 1_000, peak: 5_000));

        $reports->watch($exchange);
        $reports->live([1, 3]);
        $reports->foldWhenDue();

        static::assertSame([[100, [], 1_000, 5_000]], $progress->reports);
    }

    public function test_a_worker_reaped_by_another_launch_keeps_its_rows_and_drops_its_memory(): void
    {
        $exchange = new MemoryExchange();
        $progress = new RecordingProgress();
        $reports = new WorkerReports($progress, new SteppingClock(), 0.25);
        new ExchangeHeartbeat($exchange, 1)->beat(PulseMother::of(100, memory: 1_000, peak: 5_000));
        new ExchangeHeartbeat($exchange, 2)->beat(PulseMother::of(30, memory: 200, peak: 9_000));

        $reports->watch($exchange);
        $reports->live([1, 2]);
        $reports->foldWhenDue();
        $reports->live([1]);
        $reports->foldWhenDue();

        static::assertSame([[130, [], 1_200, 9_000], [130, [], 1_000, 9_000]], $progress->reports);
    }

    public function test_an_ended_launch_reports_its_rows_with_no_memory(): void
    {
        $exchange = new MemoryExchange();
        $progress = new RecordingProgress();
        $reports = new WorkerReports($progress, new SteppingClock(), 0.25);
        new ExchangeHeartbeat($exchange, 1)->beat(PulseMother::of(100, memory: 1_000, peak: 5_000));

        $reports->watch($exchange);
        $reports->live([]);
        $reports->foldWhenDue();

        static::assertSame([[100, [], 0, 5_000]], $progress->reports);
    }

    public function test_a_launch_nobody_listens_to_reads_no_report_when_it_ends(): void
    {
        $exchange = new MemoryExchange();
        $progress = new RecordingProgress();
        $reports = new WorkerReports($progress, new SteppingClock(), null);
        new ExchangeHeartbeat($exchange, 1)->beat(PulseMother::of(100, memory: 1_000, peak: 5_000));

        $reports->watch($exchange);
        $reports->end();

        static::assertSame(0, $progress->ended[0][0] ?? null);
    }

    public function test_a_watched_launch_without_reports_has_not_progressed(): void
    {
        $progress = new RecordingProgress();
        $reports = new WorkerReports($progress, new SteppingClock(), 0.25);

        $reports->watch(new MemoryExchange());
        $reports->foldWhenDue();

        static::assertSame([1, 0], [$progress->reportedCalls, $progress->progressedReports]);
    }

    public function test_a_malformed_report_does_not_hide_the_reports_after_it(): void
    {
        $exchange = new MemoryExchange();
        $progress = new RecordingProgress();
        $reports = new WorkerReports($progress, new SteppingClock(), 0.25);
        $exchange->report(1, 'not json');
        new ExchangeHeartbeat($exchange, 2)->beat(PulseMother::of(30, memory: 200, peak: 9_000));

        $reports->watch($exchange);
        $reports->live([2]);
        $reports->foldWhenDue();

        static::assertSame([[30, [], 200, 9_000]], $progress->reports);
    }

    public function test_a_report_of_another_shape_keeps_the_previous_report_of_that_worker(): void
    {
        $exchange = new MemoryExchange();
        $progress = new RecordingProgress();
        $reports = new WorkerReports($progress, new SteppingClock(), 0.25);
        $reports->watch($exchange);
        $reports->live([1]);
        new ExchangeHeartbeat($exchange, 1)->beat(PulseMother::of(100, memory: 1_000, peak: 5_000));
        $reports->foldWhenDue();
        $exchange->report(1, '{"rows":"many"}');
        $reports->foldWhenDue();
        $exchange->report(1, 'not json');

        $reports->foldWhenDue();

        static::assertSame([[100, [], 1_000, 5_000]], $progress->reports);
    }

    public function test_the_stages_add_up_by_id_over_every_worker(): void
    {
        $clock = new FakeClock();
        $run = StageEntries::startedRun($clock);
        $exchange = new MemoryExchange();
        $reports = new WorkerReports($run->throttle->stage(StageName::parallel), $clock, 0.25);
        new ExchangeHeartbeat($exchange, 1)->beat(PulseMother::of(100, [
            StageProgressMother::sort(100, 0.5),
        ]));
        new ExchangeHeartbeat($exchange, 2)->beat(PulseMother::of(50, [
            StageProgressMother::sort(50, 0.25),
        ]));

        $reports->watch($exchange);
        $reports->live([1, 2]);
        $reports->foldWhenDue();
        $run->throttle->beatNow();

        static::assertSame([
            150,
            [StageEntries::fields([StageProgressMother::sort(150)])],
        ], [
            ($run->recording->pulses()[count($run->recording->pulses()) - 1] ?? null)?->rowsRead,
            array_map(StageEntries::fields(...), StageEntries::named($run->recording->pulses(), StageName::sort)),
        ]);
    }

    public function test_a_worker_that_moves_to_its_next_task_keeps_its_count(): void
    {
        $clock = new FakeClock();
        $run = StageEntries::startedRun($clock);
        $exchange = new MemoryExchange();
        $reports = new WorkerReports($run->throttle->stage(StageName::parallel), $clock, 0.25);
        new ExchangeHeartbeat($exchange, 1)->beat(PulseMother::of(100, [
            StageProgressMother::sort(100),
        ]));
        new ExchangeHeartbeat($exchange, 2)->beat(PulseMother::of(50, [
            StageProgressMother::sort(50),
        ]));
        $reports->watch($exchange);
        $reports->live([1, 2]);
        $reports->foldWhenDue();
        new ExchangeHeartbeat($exchange, 1)->beat(PulseMother::of(
            120,
            [
                StageProgressMother::sort(100, ended: 1.5),
                new StageProgress(9, StageName::join, ProgressUnit::rows, null, 10, null, 1.5, null),
            ],
            beat: 2,
            elapsed: 2.0,
        ));
        $clock->modify('+1 second');

        $reports->live([1, 2]);
        $reports->foldWhenDue();
        $run->throttle->beatNow();

        static::assertSame(
            StageEntries::fields([
                StageProgressMother::sort(150),
                new StageProgress(9, StageName::join, ProgressUnit::rows, null, 10, null, 1.0, null),
            ]),
            StageEntries::fields(array_values(array_filter(
                (
                    $run->recording->pulses()[count($run->recording->pulses()) - 1] ?? throw new LogicException(
                        'the run beat',
                    )
                )->stages,
                static fn(StageProgress $stage): bool => $stage->name !== StageName::parallel,
            ))),
        );
    }

    public function test_two_sorts_of_one_launch_stay_two_entries(): void
    {
        $exchange = new MemoryExchange();
        $progress = new RecordingProgress();
        $reports = new WorkerReports($progress, new SteppingClock(), 0.25);
        new ExchangeHeartbeat($exchange, 1)->beat(PulseMother::of(12, [
            StageProgressMother::sort(24, ended: 1.0),
            new StageProgress(8, StageName::sort, ProgressUnit::rows, null, 6, null, 1.0, null),
        ]));

        $reports->watch($exchange);
        $reports->live([1]);
        $reports->foldWhenDue();

        static::assertSame(
            StageEntries::fields([
                StageProgressMother::sort(24),
                new StageProgress(8, StageName::sort, ProgressUnit::rows, null, 6, null, 1.0, null),
            ]),
            StageEntries::fields($progress->reports[0][1] ?? []),
        );
    }

    public function test_the_reads_of_the_workers_add_up_by_the_parent_id_and_a_read_without_an_id_is_dropped(): void
    {
        $clock = new FakeClock();
        $run = StageEntries::startedRun($clock);
        $exchange = new MemoryExchange();
        $reports = new WorkerReports($run->throttle->stage(StageName::parallel), $clock, 0.25);
        new ExchangeHeartbeat($exchange, 1)->beat(PulseMother::of(100, [
            new StageProgress(3, StageName::read, ProgressUnit::rows, 'memory://in/*.floe', 60, null, 0.5, 1.0),
            new StageProgress(null, StageName::read, ProgressUnit::rows, null, 40, null, 1.0, null),
        ]));
        new ExchangeHeartbeat($exchange, 2)->beat(PulseMother::of(30, [
            new StageProgress(3, StageName::read, ProgressUnit::rows, 'memory://in/*.floe', 30, null, 0.25, 0.75),
        ]));

        $reports->watch($exchange);
        $reports->live([1, 2]);
        $reports->foldWhenDue();
        $run->throttle->beatNow();

        static::assertSame(
            [StageEntries::fields([
                new StageProgress(3, StageName::read, ProgressUnit::rows, 'memory://in/*.floe', 90, null, 0.0, null),
            ])],
            array_map(StageEntries::fields(...), StageEntries::named($run->recording->pulses(), StageName::read)),
        );
    }

    public function test_a_worker_commit_without_an_id_is_dropped(): void
    {
        $exchange = new MemoryExchange();
        $progress = new RecordingProgress();
        $reports = new WorkerReports($progress, new SteppingClock(), 0.25);
        new ExchangeHeartbeat($exchange, 1)->beat(PulseMother::of(10, [
            new StageProgress(null, StageName::commit, ProgressUnit::files, 'memory://out/', 2, null, 0.0, 1.0),
            StageProgressMother::sort(20, ended: 1.0),
        ]));

        $reports->watch($exchange);
        $reports->live([1]);
        $reports->foldWhenDue();

        static::assertSame(
            StageEntries::fields([StageProgressMother::sort(20)]),
            StageEntries::fields($progress->reports[0][1] ?? []),
        );
    }

    public function test_an_entry_ends_with_its_launch_on_the_parent_clock(): void
    {
        $clock = new FakeClock();
        $run = StageEntries::startedRun($clock);
        $exchange = new MemoryExchange();
        $reports = new WorkerReports($run->throttle->stage(StageName::parallel), $clock, 0.25);
        new ExchangeHeartbeat($exchange, 1)->beat(PulseMother::of(10, [
            StageProgressMother::sort(20, ended: 2.0),
        ]));
        new ExchangeHeartbeat($exchange, 2)->beat(PulseMother::of(10, [
            StageProgressMother::sort(10),
        ]));
        $reports->watch($exchange);
        $reports->live([1, 2]);
        $reports->foldWhenDue();
        $run->throttle->beatNow();
        new ExchangeHeartbeat($exchange, 2)->beat(PulseMother::of(
            10,
            [
                StageProgressMother::sort(20, ended: 3.0),
            ],
            beat: 2,
            elapsed: 3.0,
        ));
        $clock->modify('+1 second');
        $reports->live([1, 2]);
        $reports->foldWhenDue();
        $run->throttle->beatNow();
        $clock->modify('+1500 milliseconds');

        $reports->end();
        $run->throttle->beatNow();

        static::assertSame(
            [[null], [null], [2.5]],
            array_map(
                static fn(array $entries): array => array_map(
                    static fn(StageProgress $stage): ?float => $stage->endedAtSeconds,
                    $entries,
                ),
                StageEntries::named($run->recording->pulses(), StageName::sort),
            ),
        );
    }

    public function test_a_worker_entry_never_reports_a_total(): void
    {
        $exchange = new MemoryExchange();
        $progress = new RecordingProgress();
        $reports = new WorkerReports($progress, new SteppingClock(), 0.25);
        new ExchangeHeartbeat($exchange, 1)->beat(PulseMother::of(10, [
            new StageProgress(7, StageName::read, ProgressUnit::rows, null, 10, 10, 0.0, null),
        ]));
        new ExchangeHeartbeat($exchange, 2)->beat(PulseMother::of(10, [
            new StageProgress(7, StageName::read, ProgressUnit::rows, null, 10, 20, 0.0, null),
        ]));

        $reports->watch($exchange);
        $reports->live([1, 2]);
        $reports->foldWhenDue();

        static::assertNull(($progress->reports[0][1][0] ?? null)?->total);
    }

    public function test_an_ended_launch_sends_its_totals_through_ended_with_every_entry_ended(): void
    {
        $exchange = new MemoryExchange();
        $progress = new RecordingProgress();
        $reports = new WorkerReports($progress, new SteppingClock(), 0.25);
        new ExchangeHeartbeat($exchange, 1)->beat(PulseMother::of(
            100,
            [
                StageProgressMother::sort(100, 0.5),
            ],
            memory: 1_000,
            peak: 5_000,
        ));
        new ExchangeHeartbeat($exchange, 2)->beat(PulseMother::of(30, memory: 200, peak: 9_000));
        $reports->watch($exchange);

        $reports->live([]);
        $reports->foldWhenDue();
        $reportedBeforeTheEnd = $progress->reportedCalls;
        $reports->end();

        static::assertSame([130, 0, 9_000], [
            $progress->ended[0][0] ?? null,
            $progress->ended[0][2] ?? null,
            $progress->ended[0][3] ?? null,
        ]);
        static::assertSame(
            StageEntries::fields([StageProgressMother::sort(100, 0.5, 0.5)]),
            StageEntries::fields($progress->ended[0][1] ?? []),
        );
        static::assertNull(($progress->reports[0][1][0] ?? null)?->endedAtSeconds);
        static::assertSame($reportedBeforeTheEnd, $progress->reportedCalls);
    }

    public function test_a_report_with_no_stages_adds_none(): void
    {
        $exchange = new MemoryExchange();
        $progress = new RecordingProgress();
        $reports = new WorkerReports($progress, new SteppingClock(), 0.25);
        new ExchangeHeartbeat($exchange, 1)->beat(PulseMother::of(100, [
            StageProgressMother::sort(100),
        ]));
        new ExchangeHeartbeat($exchange, 2)->beat(PulseMother::of(0));

        $reports->watch($exchange);
        $reports->live([1, 2]);
        $reports->foldWhenDue();

        static::assertSame(
            [[
                100,
                StageEntries::fields([StageProgressMother::sort(100)]),
                0,
                0,
            ]],
            array_map(static fn(array $report): array => [
                $report[0],
                StageEntries::fields($report[1]),
                $report[2],
                $report[3],
            ], $progress->reports),
        );
    }

    public function test_a_run_a_worker_step_starts_on_the_worker_config_keeps_the_entry_of_a_parent_id_apart(): void
    {
        [, $sortId] = StageEntries::startedRun()->opened(StageName::sort);
        $exchange = new MemoryExchange();
        $workerConfig = config_builder()
            ->heartbeatToParent(new ExchangeHeartbeat($exchange, 7), everySeconds: 120)
            ->build();
        $worker = $workerConfig->heartbeat() ?? throw new LogicException('a heartbeat is configured');
        $progress = new RecordingProgress();
        $reports = new WorkerReports($progress, new SteppingClock(), 0.25);

        // what a user step does when it runs a DataFrame on the FlowContext the worker hands it
        data_frame($workerConfig)->read(from_array([['id' => 1], ['id' => 2], ['id' => 3]]))->fetch();
        $worker->stage(StageName::sort, ProgressUnit::rows, $sortId)->advanced(5);
        $worker->beatNow();
        $reports->watch($exchange);
        $reports->live([7]);
        $reports->foldWhenDue();

        static::assertNotNull($sortId);
        static::assertSame(
            [[StageName::sort, 5]],
            array_map(static fn(StageProgress $stage): array => [
                $stage->name,
                $stage->count,
            ], array_values(array_filter($progress->reports[0][1] ?? [], static fn(StageProgress $stage): bool => $stage->id === $sortId))),
        );
    }

    public function test_a_parent_entry_keeps_its_count_when_a_worker_step_runs_a_dataframe_on_the_worker_config(): void
    {
        [, $sortId] = StageEntries::startedRun()->opened(StageName::sort);
        $exchange = new MemoryExchange();
        $workerConfig = config_builder()
            ->heartbeatToParent(new ExchangeHeartbeat($exchange, 7), everySeconds: 120)
            ->build();
        $worker = $workerConfig->heartbeat() ?? throw new LogicException('a heartbeat is configured');
        $rebuiltSort = $worker->stage(StageName::sort, ProgressUnit::rows, $sortId);
        $progress = new RecordingProgress();
        $reports = new WorkerReports($progress, new SteppingClock(), 0.25);

        $rebuiltSort->advanced(5);
        // what a user step does mid-task when it runs a DataFrame on the FlowContext the worker hands it
        data_frame($workerConfig)->read(from_array([['id' => 1], ['id' => 2], ['id' => 3]]))->fetch();
        $rebuiltSort->advanced(5);
        $worker->beatNow();
        $reports->watch($exchange);
        $reports->live([7]);
        $reports->foldWhenDue();

        static::assertNotNull($sortId);
        static::assertSame(
            [[StageName::sort, 10]],
            array_map(static fn(StageProgress $stage): array => [
                $stage->name,
                $stage->count,
            ], array_values(array_filter($progress->reports[0][1] ?? [], static fn(StageProgress $stage): bool => $stage->id === $sortId))),
        );
    }

    public function test_the_parent_is_not_idle_while_its_workers_are_busy_without_counting(): void
    {
        $clock = new FakeClock();
        $run = StageEntries::startedRun($clock, 1.0);
        [, $sortId] = $run->opened(StageName::sort);
        $launch = $run->throttle->stage(StageName::parallel);
        $exchange = new MemoryExchange();
        $reports = new WorkerReports($launch, new SteppingClock(), 0.25);
        $merges = [];

        foreach (range(1, 8) as $pid) {
            $worker = config_builder()
                ->clock($clock)
                ->heartbeatToParent(new ExchangeHeartbeat($exchange, $pid), everySeconds: 0.25)
                ->build()
                ->heartbeat() ?? throw new LogicException('a heartbeat is configured');
            $merge = $worker->stage(StageName::sort, ProgressUnit::rows, $sortId);
            $merge->advanced(5);
            $worker->beatNow();
            $merges[$pid] = [$worker, $merge];
        }

        $reports->watch($exchange);
        $reports->live(range(1, 8));
        $reports->foldWhenDue();

        // the second wave of a range sort merges and writes: no stage of its own, the worker process is busy
        foreach (range(1, 4) as $_) {
            $clock->modify('+2 seconds');

            foreach ($merges as [$worker]) {
                $worker->busy();
                $worker->beatNow();
            }

            $reports->live(range(1, 8));
            $reports->foldWhenDue();
        }

        $run->throttle->beatNow();

        static::assertLessThan(1.0, $run->recording->pulses()[count($run->recording->pulses()) - 1]->idleSeconds);
    }

    public function test_an_entry_stays_open_while_the_launch_runs_even_when_every_worker_sits_between_two_tasks(): void
    {
        $exchange = new MemoryExchange();
        $progress = new RecordingProgress();
        $reports = new WorkerReports($progress, new SteppingClock(), 0.25);
        new ExchangeHeartbeat($exchange, 1)->beat(PulseMother::of(5, [
            StageProgressMother::sort(5, ended: 0.5),
        ]));
        new ExchangeHeartbeat($exchange, 2)->beat(PulseMother::of(5, [
            StageProgressMother::sort(5, ended: 0.75),
        ]));
        $reports->watch($exchange);

        $reports->live([1, 2]);
        $reports->foldWhenDue();
        $reports->end();

        static::assertNull(($progress->reports[0][1][0] ?? null)?->endedAtSeconds);
        static::assertNotNull(($progress->ended[0][1][0] ?? null)?->endedAtSeconds);
    }

    public function test_a_fold_before_its_interval_passed_reads_the_clock_and_reports_nothing(): void
    {
        $clock = new FakeClock();
        $exchange = new MemoryExchange();
        $progress = new RecordingProgress();
        $reports = new WorkerReports($progress, $clock, 1.0);
        $reports->watch($exchange);
        new ExchangeHeartbeat($exchange, 1)->beat(PulseMother::of(5));

        $reports->foldWhenDue();
        $reports->foldWhenDue();
        $clock->modify('+1 second');
        $reports->foldWhenDue();

        static::assertSame([2, 2], [$progress->reportedCalls, $exchange->reportReads]);
    }

    public function test_reports_with_an_interval_listen_and_reports_without_one_do_not(): void
    {
        static::assertSame([true, false], [
            new WorkerReports(new RecordingProgress(), new FakeClock(), 0.25)->listens(),
            new WorkerReports()->listens(),
        ]);
    }

    public function test_a_second_launch_ends_with_its_own_reports_only(): void
    {
        $progress = new RecordingProgress();
        $reports = new WorkerReports($progress, new SteppingClock(), 0.25);
        $first = new MemoryExchange();
        new ExchangeHeartbeat($first, 1)->beat(PulseMother::of(100, [
            StageProgressMother::sort(100),
        ]));
        $reports->watch($first);
        $reports->live([1]);
        $reports->foldWhenDue();
        $reports->end();
        $second = new MemoryExchange();
        new ExchangeHeartbeat($second, 2)->beat(PulseMother::of(30));

        $reports->watch($second);
        $reports->live([2]);
        $reports->end();

        static::assertSame(
            [[100, 1], [30, 0]],
            array_map(static fn(array $ended): array => [$ended[0], count($ended[1])], $progress->ended),
        );
    }

    public function test_the_next_read_waits_the_interval_to_the_microsecond(): void
    {
        $clock = new FakeClock();
        $exchange = new MemoryExchange();
        $reports = new WorkerReports(new RecordingProgress(), $clock, 0.25);
        $reports->watch($exchange);

        $reports->foldWhenDue();
        $clock->modify('+249999 microseconds');
        $reports->foldWhenDue();
        $readsBeforeTheInterval = $exchange->reportReads;
        $clock->modify('+1 microsecond');
        $reports->foldWhenDue();

        static::assertSame([1, 2], [$readsBeforeTheInterval, $exchange->reportReads]);
    }

    public function test_a_fold_is_progressed_only_when_a_worker_moved_its_clock_of_the_last_progress(): void
    {
        $clock = new FakeClock();
        $exchange = new MemoryExchange();
        $progress = new RecordingProgress();
        $reports = new WorkerReports($progress, $clock, 0.25);
        new ExchangeHeartbeat($exchange, 1)->beat(new Pulse(1, 2.0, 10, [], 0, 0, 0.5));
        new ExchangeHeartbeat($exchange, 2)->beat(new Pulse(1, 2.0, 10, [], 0, 0, 0.5));
        $reports->watch($exchange);
        $progressed = [];

        $reports->foldWhenDue();
        $progressed[] = $progress->progressedReports;
        $clock->modify('+1 second');
        $reports->foldWhenDue();
        $progressed[] = $progress->progressedReports;
        new ExchangeHeartbeat($exchange, 2)->beat(new Pulse(2, 3.0, 10, [], 0, 0, 0.5));
        $clock->modify('+1 second');
        $reports->foldWhenDue();
        $progressed[] = $progress->progressedReports;

        static::assertSame([[1, 1, 2], 3], [$progressed, $progress->reportedCalls]);
    }

    public function test_an_exchange_that_fails_its_last_read_still_ends_the_launch_once(): void
    {
        $exchange = new MemoryExchange();
        $progress = new RecordingProgress();
        $reports = new WorkerReports($progress, new SteppingClock(), 0.25);
        $reports->watch($exchange);
        $exchange->failReports = true;

        $reports->end();

        static::assertSame([[0, [], 0, 0]], $progress->ended);
    }
}
