<?php

declare(strict_types=1);

namespace Flow\ETL\Tests\Unit\Runtime\Worker;

use Flow\ETL\Runtime\Worker\WorkerProcess;
use PHPUnit\Framework\TestCase;

use function strlen;
use function usleep;

use const PHP_BINARY;

final class WorkerProcessTest extends TestCase
{
    public function test_a_process_reports_its_exit_code_and_stderr_once(): void
    {
        $process = new WorkerProcess([PHP_BINARY, '-r', 'fwrite(STDERR, "oops"); exit(4);'], []);

        while ($process->exited() === null) {
            usleep(1_000);
        }

        static::assertSame(4, $process->exited());
        static::assertSame('oops', $process->stderr());
        static::assertSame(4, $process->close());
        static::assertGreaterThan(0, $process->pid());
    }

    public function test_a_process_writing_more_stderr_than_a_pipe_holds_still_exits(): void
    {
        $process = new WorkerProcess([PHP_BINARY, '-r', 'fwrite(STDERR, str_repeat("x", 131072)); exit(4);'], []);

        while ($process->exited() === null) {
            usleep(1_000);
        }

        static::assertSame(4, $process->exited());
        static::assertSame(131_072, strlen($process->stderr()));
        static::assertSame(4, $process->close());
    }

    public function test_terminate_ends_a_running_process(): void
    {
        $process = new WorkerProcess([PHP_BINARY, '-r', 'sleep(30);'], []);

        static::assertNull($process->exited());

        $process->terminate();

        static::assertNotSame(0, $process->close());
        static::assertNotNull($process->exited());
    }
}
