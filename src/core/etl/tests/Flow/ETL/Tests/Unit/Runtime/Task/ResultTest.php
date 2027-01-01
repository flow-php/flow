<?php

declare(strict_types=1);

namespace Flow\ETL\Tests\Unit\Runtime\Task;

use Error;
use Flow\ETL\Foundation\Exception\CorruptedRecordException;
use Flow\ETL\Foundation\Exception\RemoteStepException;
use Flow\ETL\Foundation\Exception\RuntimeException;
use Flow\ETL\Runtime\Task\Result;
use Flow\ETL\Runtime\Task\TaskCounts;
use LogicException;
use PHPUnit\Framework\Attributes\TestWith;
use PHPUnit\Framework\TestCase;

use function substr_count;

final class ResultTest extends TestCase
{
    public function test_a_handled_result_round_trips_its_message(): void
    {
        $result = new Result(2, 0, '', ['count' => 5], 101, 1024);

        static::assertSame('{"status":0,"pid":101,"peak_bytes":1024,"message":{"count":5}}', $result->envelope());
        static::assertEquals($result, Result::fromEnvelope(2, $result->envelope()));
    }

    #[TestWith(['Class "DOMDocument" not found'])]
    #[TestWith(['Call to undefined function pg_connect()'])]
    public function test_a_missing_class_or_function_names_the_undeclared_extension(string $message): void
    {
        static::assertStringEndsWith(
            "\n" . Result::UNDECLARED_EXTENSION,
            Result::failed(0, new RuntimeException('Failed to open file', 0, new Error($message)), 101, 1024)->output,
        );
    }

    public function test_the_undeclared_extension_follows_the_trace_once(): void
    {
        $output = Result::failed(
            0,
            new RuntimeException('Failed', 0, new Error('Class "A" not found', 0, new Error('Class "B" not found'))),
            101,
            1024,
        )->output;

        static::assertStringStartsWith(RuntimeException::class . ': Failed', $output);
        static::assertSame(1, substr_count($output, Result::UNDECLARED_EXTENSION));
    }

    public function test_another_failure_names_no_extension(): void
    {
        static::assertStringNotContainsString(
            Result::UNDECLARED_EXTENSION,
            Result::failed(0, new Error('Call to a member function x() on null'), 101, 1024)->output,
        );
        static::assertStringNotContainsString(
            Result::UNDECLARED_EXTENSION,
            Result::failed(0, new LogicException('Class "X" not found'), 101, 1024)->output,
        );
    }

    public function test_a_failed_result_round_trips_its_output(): void
    {
        $result = Result::failed(3, new LogicException('boom'), 101, 1024);

        static::assertSame(1, $result->status);
        static::assertSame(101, $result->pid);
        static::assertSame(1024, $result->peakBytes);
        static::assertStringStartsWith("LogicException: boom\n#0", $result->output);
        static::assertSame(LogicException::class, $result->exceptionClass);
        static::assertEquals($result, Result::fromEnvelope(3, $result->envelope()));
    }

    public function test_a_refused_corrupted_record_round_trips_its_values(): void
    {
        $refused = new CorruptedRecordException(
            'file:///orders.csv',
            16,
            4,
            '3 fields, the header has 2',
            '3,c,x',
            ['3', 'c', 'x'],
        );
        $result = Result::failed(1, $refused, 101, 1024);

        static::assertSame(['corrupted_record' => $refused->toRecord()], $result->message);
        static::assertEquals($result, Result::fromEnvelope(1, $result->envelope()));
    }

    public function test_a_crash_carries_no_exception_class(): void
    {
        $result = Result::fromEnvelope(4, '{"status":137,"pid":101,"output":"worker gave up"}');

        static::assertNull($result->exceptionClass);
        static::assertEquals($result, Result::fromEnvelope(4, $result->envelope()));
    }

    public function test_a_crash_carries_the_pid_and_no_peak(): void
    {
        $result = new Result(4, 137, 'worker gave up', [], 101, null);

        static::assertSame(
            '{"status":137,"pid":101,"peak_bytes":null,"output":"worker gave up","exception_class":null,"message":[]}',
            $result->envelope(),
        );
        static::assertEquals($result, Result::fromEnvelope(4, $result->envelope()));
    }

    public function test_a_handled_result_answers_its_counts_and_what_it_wrote(): void
    {
        $result = new Result(
            0,
            0,
            '',
            [
                'counts' => new TaskCounts(3, true, 2, false)->normalize(),
                'written' => ['rows' => 2],
                'read_failure' => null,
            ],
            101,
            1024,
        );

        static::assertEquals(new TaskCounts(3, true, 2, false), $result->counts());
        static::assertSame(['rows' => 2], $result->written());
        static::assertNull($result->readFailure('split'));
    }

    public function test_a_read_failure_is_a_remote_step_exception_labelled_by_the_stage(): void
    {
        $failure = new Result(
            1,
            0,
            '',
            [
                'read_failure' => ['class' => 'RuntimeException', 'output' => 'RuntimeException: disk gone'],
            ],
            101,
            1024,
        )->readFailure('split');

        static::assertInstanceOf(RemoteStepException::class, $failure);
        static::assertSame('RuntimeException', $failure->remoteClass());
        static::assertSame("Split 1 failed in a shipped step:\nRuntimeException: disk gone", $failure->getMessage());
    }

    public function test_a_thrown_task_fails_with_its_class_and_output(): void
    {
        $failure = Result::failed(3, new LogicException('boom'), 101, 1024)->failure('split');

        static::assertInstanceOf(RemoteStepException::class, $failure);
        static::assertSame(LogicException::class, $failure->remoteClass());
        static::assertStringStartsWith(
            "Split 3 failed in a shipped step:\nLogicException: boom",
            $failure->getMessage(),
        );
    }

    public function test_a_crashed_worker_fails_with_its_status_and_no_class(): void
    {
        $failure = new Result(4, 137, 'worker gave up', [], 101, null)->failure('split');

        static::assertInstanceOf(RemoteStepException::class, $failure);
        static::assertNull($failure->remoteClass());
        static::assertStringContainsString("Task 4 failed with status 137:\nworker gave up", $failure->getMessage());
    }

    public function test_a_refused_corrupted_record_fails_as_one_caused_by_the_remote_failure(): void
    {
        $failure = Result::failed(
            1,
            new CorruptedRecordException(
                'file:///orders.csv',
                16,
                4,
                '3 fields, the header has 2',
                '3,c,x',
                ['3', 'c', 'x'],
            ),
            101,
            1024,
        )->failure('split');

        static::assertInstanceOf(CorruptedRecordException::class, $failure);
        static::assertInstanceOf(RemoteStepException::class, $failure->getPrevious());
    }

    #[TestWith(['{}'])]
    #[TestWith(['{"status":"x","pid":101,"message":{}}'])]
    public function test_an_envelope_without_an_integer_status_is_refused(string $envelope): void
    {
        $this->expectException(RuntimeException::class);
        $this->expectExceptionMessageIsOrContains('Result 3 envelope has no integer "status"');

        Result::fromEnvelope(3, $envelope);
    }

    #[TestWith(['{'])]
    #[TestWith(['{"status":"x"}'])]
    #[TestWith(['{"status":0,"pid":101}'])]
    #[TestWith(['{"status":0,"message":{}}'])]
    #[TestWith(['{"status":0,"pid":"101","message":{}}'])]
    #[TestWith(['{"status":0,"pid":101,"peak_bytes":"1024","message":{}}'])]
    #[TestWith(['{"status":2,"pid":101}'])]
    #[TestWith(['{"status":1,"pid":101,"output":"boom","exception_class":7}'])]
    public function test_an_invalid_envelope_is_refused(string $envelope): void
    {
        $this->expectException(RuntimeException::class);

        Result::fromEnvelope(0, $envelope);
    }
}
