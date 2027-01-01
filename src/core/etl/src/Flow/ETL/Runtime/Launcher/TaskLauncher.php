<?php

declare(strict_types=1);

namespace Flow\ETL\Runtime\Launcher;

use Flow\ETL\Foundation\Exception\InvalidArgumentException;
use Flow\ETL\Runtime\Task\Result;
use Flow\ETL\Runtime\Task\Task;
use Flow\ETL\Runtime\Worker\WorkerContext;
use Generator;

interface TaskLauncher
{
    /**
     * Cheap, no I/O.
     */
    public function capacity(): Capacity;

    /**
     * Destroying the generator stops this launch's workers and destroys its exchange before control returns.
     *
     * @param non-empty-list<Task> $tasks
     * @param int<1, max> $concurrency
     * @param int<1, max> $window
     * @param WorkerReports $reports this launch's: watch() its exchange once, live() and foldWhenDue() while it runs, end() once
     *
     * @throws InvalidArgumentException
     *
     * @return Generator<int, Result> in completion order
     */
    public function launch(
        array $tasks,
        WorkerContext $context,
        int $concurrency,
        int $window,
        WorkerReports $reports,
    ): Generator;
}
