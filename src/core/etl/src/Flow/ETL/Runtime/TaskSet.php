<?php

declare(strict_types=1);

namespace Flow\ETL\Runtime;

use DateTimeZone;
use Flow\ETL\Foundation\Clock\SystemClock;
use Flow\ETL\Foundation\Exception\CorruptedRecordException;
use Flow\ETL\Foundation\Exception\InvalidLogicException;
use Flow\ETL\Foundation\Exception\RemoteStepException;
use Flow\ETL\Foundation\Progress;
use Flow\ETL\Foundation\VoidProgress;
use Flow\ETL\IO\Extractor\Signal;
use Flow\ETL\Runtime\ErrorHandler\ExtractionAction;
use Flow\ETL\Runtime\ErrorHandler\ExtractionError;
use Flow\ETL\Runtime\Executor\RunCounts;
use Flow\ETL\Runtime\Executor\SourceCount;
use Flow\ETL\Runtime\Launcher\TaskLauncher;
use Flow\ETL\Runtime\Launcher\WorkerReports;
use Flow\ETL\Runtime\Read\SideRead;
use Flow\ETL\Runtime\Task\Result;
use Flow\ETL\Runtime\Task\Task;
use Flow\ETL\Runtime\Task\TaskInput;
use Flow\ETL\Runtime\Task\TaskOutput;
use Flow\ETL\Runtime\Worker\WorkerContext;
use Flow\ETL\Storage\RowsStorage;
use Flow\ETL\Values\Rows;
use Generator;
use Psr\Clock\ClockInterface;

use function array_key_exists;
use function count;

final class TaskSet
{
    /**
     * @var array<int, array<int, array<array-key, mixed>>> side => split index => normalized written
     */
    private array $written = [];

    /**
     * @var list<int> side-0 task indices only
     */
    private array $consumed = [];

    private readonly WorkerReports $reports;

    private bool $stopped = false;

    /**
     * @param non-empty-list<Task> $tasks
     * @param int<1, max> $workers
     * @param non-empty-string $stage telemetry stage and failure label
     */
    private function __construct(
        private readonly TaskLauncher $launcher,
        private readonly WorkerContext $context,
        private readonly array $tasks,
        private readonly int $workers,
        private readonly string $stage,
        Progress $progress,
        ClockInterface $clock,
    ) {
        $this->reports = new WorkerReports($progress, $clock, $context->heartbeatSeconds);
    }

    /**
     * @param list<Task> $tasks
     * @param int<0, max> $bytes on-disk bytes the tasks cover
     * @param non-empty-string $stage
     */
    public static function of(
        TaskLauncher $launcher,
        WorkerContext $context,
        array $tasks,
        int $bytes,
        string $stage,
        Progress $progress = new VoidProgress(),
        ClockInterface $clock = new SystemClock(new DateTimeZone('UTC')),
    ): ?self {
        if ($tasks === []) {
            return null;
        }

        $workers = $launcher->capacity()->workers(count($tasks), $bytes);

        return $workers < 2 ? null : self::launch($launcher, $context, $tasks, $workers, $stage, $progress, $clock);
    }

    /**
     * @param non-empty-list<Task> $tasks
     * @param int<1, max> $workers
     * @param non-empty-string $stage
     */
    public static function launch(
        TaskLauncher $launcher,
        WorkerContext $context,
        array $tasks,
        int $workers,
        string $stage,
        Progress $progress = new VoidProgress(),
        ClockInterface $clock = new SystemClock(new DateTimeZone('UTC')),
    ): self {
        return new self($launcher, $context, $tasks, $workers, $stage, $progress, $clock);
    }

    /**
     * @throws CorruptedRecordException
     * @throws RemoteStepException
     *
     * @return Generator<int, Result>
     */
    public function results(): Generator
    {
        $buffered = [];
        $next = 0;

        foreach ($this->launcher->launch(
            $this->tasks,
            $this->context,
            $this->workers,
            2 * $this->workers,
            $this->reports,
        ) as $result) {
            $buffered[$result->index] = $result;

            while (array_key_exists($next, $buffered)) {
                $ready = $buffered[$next];
                unset($buffered[$next]);
                $next++;

                if ($ready->status !== 0) {
                    throw $ready->failure($this->stage);
                }

                yield $ready;
            }
        }
    }

    /**
     * @param array<int, TaskInput> $inputs task index => input
     * @param array<int, array<int, TaskOutput>> $outputs side => split index; task index = earlier sides' counts + split
     * @param list<SideRead> $sides [] for tasks that read buckets
     *
     * @throws CorruptedRecordException
     * @throws RemoteStepException a failed task, or a read failure the handler propagated
     *
     * @return Generator<int, Rows, null|Signal, void>
     */
    public function rows(
        array $inputs,
        array $outputs,
        array $sides,
        RowsStorage $storage,
        FlowContext $context,
        ?RunCounts $counts = null,
    ): Generator {
        /** @var array<int, null|SourceCount> $reads */
        $reads = [];
        /** @var array<int, bool> $complete */
        $complete = [];

        foreach ($sides as $index => $side) {
            $reads[$index] = $counts?->open($side->source, $side->criteria->narrows());
            $complete[$index] = true;
        }

        $ended = [];
        $extraction = null;
        $results = $this->loggedResults($context);

        try {
            foreach ($results as $result) {
                $side = 0;
                $split = $result->index;

                while ($side < (count($outputs) - 1) && $split >= count($outputs[$side] ?? [])) {
                    $split -= count($outputs[$side] ?? []);
                    $side++;
                }

                if (array_key_exists($side, $ended)) {
                    continue;
                }

                $failure = $result->readFailure($this->stage);

                if ($failure !== null) {
                    $source = (
                        $sides[$side] ?? throw InvalidLogicException::because(
                            'A read failure of task %d belongs to no side',
                            $result->index,
                        )
                    )->source;

                    if (
                        $context->errorHandler()->onExtraction(new ExtractionError($failure, $source))
                        === ExtractionAction::propagate
                    ) {
                        $context->telemetry()->logger()->error('Error during extraction.', ['exception' => $failure]);
                        $extraction = $failure;

                        break;
                    }

                    $ended[$side] = true;
                }

                $output = $outputs[$side][$split] ?? throw InvalidLogicException::because(
                    'No output was sent for task %d',
                    $result->index,
                );
                $taskCounts = $result->counts();
                $written = $result->written();

                ($reads[$side] ?? null)?->counted($taskCounts->sourceRows);

                if ($result->peakBytes !== null) {
                    $counts?->worker($result->pid, $result->peakBytes);
                }

                $complete[$side] = ($complete[$side] ?? true) && $taskCounts->complete && $failure === null;

                if ($side === 0) {
                    $this->consumed[] = $result->index;
                }

                $context->telemetry()->taskCompleted($result->index, $this->stage, [
                    'source_rows' => $taskCounts->sourceRows,
                    'output_rows' => $taskCounts->outputRows,
                ]);

                if ($taskCounts->limitReached) {
                    $context->telemetry()->limitReached([$this->stage => $result->index]);
                }

                foreach (($inputs[$result->index] ?? null)?->ids() ?? [] as $id) {
                    $storage->remove($id);
                }

                $this->written[$side][$split] = $written;
                $collected = $output->collect($written, $taskCounts, $storage, $context->backend(), $counts);

                // a parent that takes a while over one result still sees the workers
                while ($collected->valid()) {
                    /** @var Rows $batch a valid generator holds a batch */
                    $batch = $collected->current();
                    $signal = yield $collected->key() => $batch;
                    // rows that reach the parent are progress, also when every worker is done and reports nothing
                    $context->config->heartbeat()?->busy();
                    $this->reports->foldWhenDue();
                    $collected->send($signal);
                }

                $this->stopped = $collected->getReturn();

                // a stop is a completed run; a one-sided read whose source ended drops its later tasks
                if ($this->stopped || $failure !== null && count($sides) < 2) {
                    break;
                }
            }
        } finally {
            // the launcher contract: once its generator is destroyed the workers have exited and the exchange is gone
            unset($results);
        }

        if ($extraction !== null) {
            throw $extraction;
        }

        if (!$this->stopped) {
            foreach ($reads as $index => $read) {
                if ($complete[$index] ?? false) {
                    $read?->closed();
                }
            }
        }
    }

    /**
     * @throws CorruptedRecordException
     * @throws RemoteStepException
     *
     * @return Generator<int, Result>
     */
    private function loggedResults(FlowContext $context): Generator
    {
        try {
            yield from $this->results();
        } catch (RemoteStepException|CorruptedRecordException $failed) {
            $context->telemetry()->logger()->error('Error during ETL pipeline execution.', ['exception' => $failed]);

            throw $failed;
        }
    }

    /**
     * @return list<int> side-0 tasks whose staged files commit
     */
    public function tasks(): array
    {
        return $this->consumed;
    }

    public function stopped(): bool
    {
        return $this->stopped;
    }

    /**
     * @return int<1, max>
     */
    public function workers(): int
    {
        return $this->workers;
    }

    /**
     * @return array<int, array<array-key, mixed>> split index => normalized written
     */
    public function written(int $side): array
    {
        return $this->written[$side] ?? [];
    }
}
