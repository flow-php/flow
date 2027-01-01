<?php

declare(strict_types=1);

namespace Flow\ETL\Tests\Unit\Runtime\Launcher;

use Flow\ETL\Runtime\Launcher\Capacity;
use Flow\ETL\Runtime\Launcher\ProcessLauncher;
use PHPUnit\Framework\TestCase;

final class ProcessLauncherTest extends TestCase
{
    public function test_one_task_per_worker_and_a_batch_of_one_row_are_accepted(): void
    {
        $capacity = new Capacity(slots: 2);

        static::assertSame(
            $capacity,
            new ProcessLauncher($capacity, maxTasksPerWorker: 1, rowsBatchSize: 1)->capacity(),
        );
    }
}
