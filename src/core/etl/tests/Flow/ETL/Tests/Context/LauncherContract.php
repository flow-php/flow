<?php

declare(strict_types=1);

namespace Flow\ETL\Tests\Context;

use Flow\ETL\Runtime\Launcher\TaskLauncher;
use Flow\ETL\Runtime\Launcher\WorkerReports;
use Flow\ETL\Runtime\Task\Result;
use Flow\ETL\Runtime\Task\Task;
use Flow\ETL\Runtime\Worker\WorkerContext;
use Flow\ETL\Tests\Double\EchoTask;
use RuntimeException;

use function iterator_to_array;

final class LauncherContract
{
    /**
     * @param non-empty-list<Task> $firstTasks
     *
     * @return array{first: list<int>, second: list<int>}
     */
    public static function interleaved(TaskLauncher $launcher, array $firstTasks): array
    {
        $first = $launcher->launch($firstTasks, WorkerContext::readOnly(), 2, 3, new WorkerReports());
        $firstIndexes = [($first->current() ?? throw new RuntimeException('launch A yielded nothing'))->index];
        $secondIndexes = [];

        foreach ($launcher->launch(
            self::echoes('b', 3),
            WorkerContext::readOnly(),
            2,
            3,
            new WorkerReports(),
        ) as $result) {
            $secondIndexes[] = $result->index;
        }

        $first->next();

        while ($first->valid()) {
            $firstIndexes[] = ($first->current() ?? throw new RuntimeException('launch A ended early'))->index;
            $first->next();
        }

        return ['first' => $firstIndexes, 'second' => $secondIndexes];
    }

    public static function abandoned(TaskLauncher $launcher): void
    {
        $launch = $launcher->launch(self::echoes('a', 3), WorkerContext::readOnly(), 2, 3, new WorkerReports());
        $launch->current();
        unset($launch);
    }

    /**
     * @param non-empty-list<Task> $tasks
     * @param int<1, max> $concurrency
     * @param int<1, max> $window
     *
     * @return list<Result>
     */
    public static function results(TaskLauncher $launcher, array $tasks, int $concurrency, int $window): array
    {
        return iterator_to_array(
            $launcher->launch($tasks, WorkerContext::readOnly(), $concurrency, $window, new WorkerReports()),
            false,
        );
    }

    /**
     * @return non-empty-list<Task>
     */
    public static function echoes(string $prefix, int $count): array
    {
        $tasks = [Task::of(new EchoTask($prefix . '0'), 0)];

        for ($i = 1; $i < $count; $i++) {
            $tasks[] = Task::of(new EchoTask($prefix . $i), $i);
        }

        return $tasks;
    }
}
