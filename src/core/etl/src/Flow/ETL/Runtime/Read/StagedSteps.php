<?php

declare(strict_types=1);

namespace Flow\ETL\Runtime\Read;

use Flow\ETL\Foundation\Exception\RuntimeException;
use Flow\ETL\Foundation\Progress;
use Flow\ETL\Foundation\ProgressStages;
use Flow\ETL\Foundation\ProgressUnit;
use Flow\ETL\Foundation\StageName;
use Flow\ETL\IO\CorruptedRecordsRouter;
use Flow\ETL\IO\Extractor\Reader;
use Flow\ETL\IO\Loader;
use Flow\ETL\IO\Loader\File\FileCommit;
use Flow\ETL\IO\Loader\File\FileLoader;
use Flow\ETL\Operators\Processor;
use Flow\ETL\Operators\Transformer;
use Flow\ETL\Planning\Physical\BranchPipeline;
use Flow\ETL\Planning\Physical\JoinStep;
use Flow\ETL\Planning\Physical\PipelineSteps;
use Flow\ETL\Planning\Physical\TransactionGroup;
use SplObjectStorage;

use function max;

final readonly class StagedSteps
{
    /**
     * @param list<JoinStep|Loader|Processor|BranchPipeline|TransactionGroup|Transformer> $steps
     * @param list<JoinStep|Loader|Processor|BranchPipeline|TransactionGroup|Transformer> $after
     * @param list<FileCommit> $commits one per FileLoader of $steps then $after, in step order
     * @param list<?Progress> $planned the stage the planner gave each commit's loader, in the order of $commits
     * @param null|SplObjectStorage<Loader, Progress> $writes the plan's write stages, by the plan's loader
     */
    private function __construct(
        private array $steps,
        private array $after,
        private array $commits,
        private array $planned,
        private ?FileCommit $rejects,
        private ?SplObjectStorage $writes,
    ) {}

    /**
     * A loader whose save mode drops the write (Ignore over existing parts) leaves every task.
     *
     * @param list<JoinStep|Loader|Processor|BranchPipeline|TransactionGroup|Transformer> $steps
     * @param list<JoinStep|Loader|Processor|BranchPipeline|TransactionGroup|Transformer> $after
     * @param non-empty-string $runId
     * @param null|SplObjectStorage<Loader|Transformer, Progress> $plannedStages the plan's commit and join_each stages; null: nothing planned
     * @param null|SplObjectStorage<Loader, Progress> $plannedWrites the plan's write stages; null: nothing planned
     *
     * @throws RuntimeException
     */
    public static function admit(
        array $steps,
        array $after,
        string $runId,
        int $tasks,
        ?SplObjectStorage $plannedStages,
        ?SplObjectStorage $plannedWrites = null,
    ): self {
        $commits = [];
        $planned = [];

        /** @var array<string, list<JoinStep|Loader|Processor|BranchPipeline|TransactionGroup|Transformer>> $kept */
        $kept = ['steps' => [], 'after' => []];

        foreach (['steps' => $steps, 'after' => $after] as $position => $list) {
            foreach ($list as $step) {
                if ($step instanceof FileLoader) {
                    $commit = $step->commit($runId, max(1, $tasks));

                    if ($commit === null) {
                        continue;
                    }

                    $commits[] = $commit;
                    $planned[] = $plannedStages !== null && $plannedStages->offsetExists($step)
                        ? $plannedStages[$step]
                        : null;
                }

                $kept[$position][] = $step;
            }
        }

        return new self($kept['steps'], $kept['after'], $commits, $planned, null, $plannedWrites);
    }

    /**
     * null on a dropped write: a task without the reject loader would refuse records serial routes, so the read stays.
     *
     * @param non-empty-string $runId
     *
     * @throws RuntimeException
     */
    public function withRejects(Reader $reader, string $runId, int $tasks): ?self
    {
        $rejects = $reader instanceof CorruptedRecordsRouter ? $reader->corruptedRecordsLoader() : null;

        if (!$rejects instanceof FileLoader) {
            return $this;
        }

        $commit = $rejects->commit($runId, max(1, $tasks));

        return $commit === null
            ? null
            : new self($this->steps, $this->after, $this->commits, $this->planned, $commit, $this->writes);
    }

    /**
     * @param list<int> $tasks
     */
    public function commit(array $tasks, ProgressStages $stages): void
    {
        foreach ([...$this->commits, ...($this->rejects === null ? [] : [$this->rejects])] as $index => $commit) {
            // a commit stands where the planner put its loader, as in a serial run; the rejects have no planned stage
            $progress = $this->planned[$index] ?? $stages->stage(
                StageName::commit,
                ProgressUnit::files,
                subject: $commit->location(),
            );
            $commit->commit($tasks, $progress);
            $progress->done();
        }
    }

    public function discard(): void
    {
        foreach ($this->commits as $commit) {
            $commit->abort();
        }

        $this->rejects?->abort();
    }

    public function rejectsForTask(Reader $reader, int $index): ?Loader
    {
        if ($this->rejects === null || !$reader instanceof CorruptedRecordsRouter) {
            return null;
        }

        $loader = $reader->corruptedRecordsLoader();

        return $loader instanceof FileLoader ? $loader->inTask($this->rejects->task($index)) : null;
    }

    /**
     * @param list<JoinStep|Loader|Processor|BranchPipeline|TransactionGroup|Transformer> $between
     */
    public function forTask(int $index, array $between = []): PipelineSteps
    {
        $k = 0;

        /** @var array<string, list<JoinStep|Loader|Processor|BranchPipeline|TransactionGroup|Transformer>> $swapped */
        $swapped = ['steps' => [], 'after' => []];
        /** @var SplObjectStorage<Loader, Progress> $writes */
        $writes = new SplObjectStorage();

        foreach (['steps' => $this->steps, 'after' => $this->after] as $position => $list) {
            foreach ($list as $step) {
                $taskStep = $step;

                if ($step instanceof FileLoader) {
                    $taskStep = $step->inTask($this->commits[$k]->task($index));
                    $k++;
                }

                // the task writes through its own copy of a FileLoader, so its write stage is keyed by that copy
                if ($step instanceof Loader && $taskStep instanceof Loader && $this->writes?->offsetExists($step)) {
                    $writes->offsetSet($taskStep, $this->writes->offsetGet($step));
                }

                $swapped[$position][] = $taskStep;
            }
        }

        return new PipelineSteps(
            [...$swapped['steps'], ...$between, ...$swapped['after']],
            null,
            null,
            $writes->count() === 0 ? null : $writes,
        );
    }
}
