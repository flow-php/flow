<?php

declare(strict_types=1);

namespace Flow\ETL\Tests\Unit\Runtime\Worker;

use Flow\ETL\Foundation\Clock\FakeClock;
use Flow\ETL\Foundation\Describe\Json;
use Flow\ETL\Foundation\Exception\RuntimeException;
use Flow\ETL\Foundation\StageName;
use Flow\ETL\Foundation\StageProgress;
use Flow\ETL\Runtime\ErrorHandler\IgnoreError;
use Flow\ETL\Runtime\Launcher\WorkerReports;
use Flow\ETL\Runtime\Task\Result;
use Flow\ETL\Runtime\Task\Task;
use Flow\ETL\Runtime\Worker\ExchangeHeartbeat;
use Flow\ETL\Runtime\Worker\WorkerContext;
use Flow\ETL\Runtime\Worker\WorkerLoop;
use Flow\ETL\Tests\Context\StageEntries;
use Flow\ETL\Tests\Double\EchoTask;
use Flow\ETL\Tests\Double\FailingTask;
use Flow\ETL\Tests\Double\MemoryExchange;
use Flow\ETL\Tests\Double\ReportingTask;
use Flow\ETL\Tests\Double\SteppingClock;
use Flow\ETL\Tests\Double\WorkerRuntimeTask;
use Flow\ETL\Values\Column\PhpBackend;
use PHPUnit\Framework\TestCase;

use function array_map;
use function count;
use function Flow\ETL\DSL\config_builder;
use function getmypid;

final class WorkerLoopTest extends TestCase
{
    public function test_it_handles_every_task_until_the_exchange_is_closed_and_drained(): void
    {
        $exchange = new MemoryExchange();
        $exchange->publish(Task::of(new EchoTask('a'), 0));
        $exchange->publish(Task::of(new EchoTask('b'), 1));
        $exchange->close();

        static::assertSame(2, new WorkerLoop()->run(
            $exchange,
            config_builder()->build(),
            WorkerContext::readOnly(),
            10,
            1,
        ));
        static::assertSame('a', Result::fromEnvelope(0, $exchange->results[0])->message['value']);
        static::assertSame('b', Result::fromEnvelope(1, $exchange->results[1])->message['value']);
        static::assertSame([], $exchange->running);
    }

    public function test_each_handled_task_leaves_a_progress_report_that_counts_every_task_of_the_worker_even_before_a_beat_is_due(): void
    {
        [$sort, $sortId] = StageEntries::startedRun()->opened(StageName::sort);
        $exchange = new MemoryExchange();
        $exchange->publish(Task::of(new ReportingTask(StageName::sort, 5, 0, $sort), 0));
        $exchange->publish(Task::of(new ReportingTask(StageName::sort, 5, 0, $sort), 1));
        $exchange->close();

        new WorkerLoop()->run(
            $exchange,
            config_builder()
                ->clock(new FakeClock())
                ->heartbeat(new ExchangeHeartbeat($exchange, 7), everySeconds: 120)
                ->build(),
            WorkerContext::readOnly(),
            10,
            1,
        );

        $report = ExchangeHeartbeat::decoded($exchange->reports()[7] ?? '');
        static::assertNotNull($report);
        static::assertSame(10, $report['rows']);
        static::assertSame(
            [[$sortId, StageName::sort, 10]],
            array_map(static fn(array $stage): array => [
                $stage['id'],
                $stage['name'],
                $stage['count'],
            ], $report['stages']),
        );
    }

    public function test_two_tasks_of_one_worker_on_one_parent_stage_add_up_to_one_entry_in_the_parent_pulse(): void
    {
        $run = StageEntries::startedRun();
        [$sort, $sortId] = $run->opened(StageName::sort);
        $exchange = new MemoryExchange();
        $exchange->publish(Task::of(new ReportingTask(StageName::sort, 5, 0, $sort), 0));
        $exchange->publish(Task::of(new ReportingTask(StageName::sort, 5, 0, $sort), 1));
        $exchange->close();
        $reports = new WorkerReports($run->throttle->stage(StageName::parallel), new SteppingClock(), 0.25);

        new WorkerLoop()->run(
            $exchange,
            config_builder()
                ->clock(new FakeClock())
                ->heartbeatToParent(new ExchangeHeartbeat($exchange, 7), everySeconds: 120)
                ->build(),
            WorkerContext::readOnly(),
            10,
            1,
        );
        $reports->watch($exchange);
        $reports->live([7]);
        $reports->foldWhenDue();
        $run->throttle->beatNow();

        static::assertSame(
            [[$sortId, 10]],
            array_map(
                static fn(array $stage): array => [$stage['id'], $stage['count']],
                ExchangeHeartbeat::decoded($exchange->reports()[7] ?? '')['stages'] ?? [],
            ),
        );
        static::assertSame(
            [[$sortId, 10]],
            array_map(
                static fn(StageProgress $stage): array => [$stage->id, $stage->count],
                StageEntries::named([
                    $run->recording->pulses()[count($run->recording->pulses()) - 1],
                ], StageName::sort)[0] ?? [],
            ),
        );
    }

    public function test_every_result_carries_the_worker_pid_and_its_peak(): void
    {
        $exchange = new MemoryExchange();
        $exchange->publish(Task::of(new EchoTask('a'), 0));
        $exchange->publish(Task::of(new FailingTask(), 1));
        $exchange->close();

        new WorkerLoop()->run($exchange, config_builder()->build(), WorkerContext::readOnly(), 10, 1);

        foreach ([0, 1] as $index) {
            $result = Result::fromEnvelope($index, $exchange->results[$index]);

            static::assertSame(getmypid(), $result->pid);
            static::assertGreaterThan(0, $result->peakBytes);
        }
    }

    public function test_a_failing_task_completes_with_status_one_and_the_loop_goes_on(): void
    {
        $exchange = new MemoryExchange();
        $exchange->publish(Task::of(new FailingTask(), 0));
        $exchange->publish(Task::of(new EchoTask('b'), 1));
        $exchange->close();

        static::assertSame(2, new WorkerLoop()->run(
            $exchange,
            config_builder()->build(),
            WorkerContext::readOnly(),
            10,
            1,
        ));
        static::assertSame(1, Result::fromEnvelope(0, $exchange->results[0])->status);
        static::assertStringContainsString(
            'RuntimeException: boom',
            Result::fromEnvelope(0, $exchange->results[0])->output,
        );
        static::assertSame(0, Result::fromEnvelope(1, $exchange->results[1])->status);
    }

    public function test_every_task_runs_in_a_context_of_the_worker_context_over_the_config(): void
    {
        $exchange = new MemoryExchange();
        $exchange->publish(Task::of(new WorkerRuntimeTask(), 0));
        $exchange->close();

        new WorkerLoop()->run(
            $exchange,
            config_builder()->backend(new PhpBackend())->build(),
            new WorkerContext(new PhpBackend(), new IgnoreError()),
            1,
            1,
        );

        $message = Result::fromEnvelope(0, $exchange->results[0])->message;

        static::assertSame(PhpBackend::class, $message['backend']);
        static::assertSame(IgnoreError::class, $message['error_handler']);
    }

    public function test_every_handler_is_rebuilt_with_the_memory_share_of_the_worker(): void
    {
        $exchange = new MemoryExchange();
        $exchange->publish(Task::of(new WorkerRuntimeTask(), 0));
        $exchange->close();

        new WorkerLoop()->run($exchange, config_builder()->build(), WorkerContext::readOnly(), 10, 4);

        static::assertSame(4, Result::fromEnvelope(0, $exchange->results[0])->message['memory_share']);
    }

    public function test_the_loop_returns_once_max_tasks_were_handled(): void
    {
        $exchange = new MemoryExchange();
        $exchange->publish(Task::of(new EchoTask('a'), 0));
        $exchange->publish(Task::of(new EchoTask('b'), 1));

        static::assertSame(1, new WorkerLoop()->run(
            $exchange,
            config_builder()->build(),
            WorkerContext::readOnly(),
            1,
            1,
        ));
        static::assertArrayNotHasKey(1, $exchange->results);
    }

    public function test_a_closed_empty_exchange_returns_at_once(): void
    {
        $exchange = new MemoryExchange();
        $exchange->close();

        static::assertSame(0, new WorkerLoop()->run(
            $exchange,
            config_builder()->build(),
            WorkerContext::readOnly(),
            10,
            1,
        ));
    }

    public function test_an_unsupported_format_is_refused(): void
    {
        $exchange = new MemoryExchange();
        $exchange->publish(
            new Task(Json::encode(['format' => Task::FORMAT + 1, 'index' => 0, 'handler' => []]), 0, false),
        );
        $exchange->close();

        $this->expectException(RuntimeException::class);
        $this->expectExceptionMessageIsOrContains('Unsupported task format: {"format":3}');

        new WorkerLoop()->run($exchange, config_builder()->build(), WorkerContext::readOnly(), 10, 1);
    }

    public function test_an_index_that_does_not_match_the_claim_is_refused(): void
    {
        $exchange = new MemoryExchange();
        $exchange->publish(new Task(Json::encode(['format' => Task::FORMAT, 'index' => 5, 'handler' => []]), 0, false));
        $exchange->close();

        $this->expectException(RuntimeException::class);
        $this->expectExceptionMessageIsOrContains('Task 0 carries index {"index":5}');

        new WorkerLoop()->run($exchange, config_builder()->build(), WorkerContext::readOnly(), 10, 1);
    }

    public function test_a_task_without_a_handler_fails_without_killing_the_loop(): void
    {
        $exchange = new MemoryExchange();
        $exchange->publish(new Task(Json::encode(['format' => Task::FORMAT, 'index' => 0]), 0, false));
        $exchange->close();

        new WorkerLoop()->run($exchange, config_builder()->build(), WorkerContext::readOnly(), 10, 1);

        static::assertStringContainsString(
            'Task 0 carries no handler',
            Result::fromEnvelope(0, $exchange->results[0])->output,
        );
    }
}
