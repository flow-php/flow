<?php

declare(strict_types=1);

namespace Flow\ETL\Runtime\Read;

use Flow\ETL\Foundation\Describe\Describable;
use Flow\ETL\Foundation\Exception\InvalidLogicException;
use Flow\ETL\Foundation\Progress;
use Flow\ETL\Foundation\StageName;
use Flow\ETL\Foundation\VoidProgress;
use Flow\ETL\IO\CorruptedRecordsRouter;
use Flow\ETL\IO\Extractor\Criteria;
use Flow\ETL\IO\Extractor\Signal;
use Flow\ETL\IO\Extractor\Split;
use Flow\ETL\IO\Extractor\SplittableExtractor;
use Flow\ETL\IO\Loader;
use Flow\ETL\Operators\Join\BroadcastJoin;
use Flow\ETL\Operators\Join\HashJoin;
use Flow\ETL\Operators\Processor;
use Flow\ETL\Operators\Transformer;
use Flow\ETL\Planning\Logical\Node\Read;
use Flow\ETL\Planning\Physical\BranchPipeline;
use Flow\ETL\Planning\Physical\JoinStep;
use Flow\ETL\Planning\Physical\PipelineSteps;
use Flow\ETL\Planning\Physical\TransactionGroup;
use Flow\ETL\Runtime\Executor\RunCounts;
use Flow\ETL\Runtime\FlowContext;
use Flow\ETL\Runtime\Launcher\LaunchCut;
use Flow\ETL\Runtime\Launcher\TaskLauncher;
use Flow\ETL\Runtime\Shuffle\BucketNames;
use Flow\ETL\Runtime\Shuffle\Routing;
use Flow\ETL\Runtime\Shuffle\Shuffle;
use Flow\ETL\Runtime\Shuffle\ShuffleLaunch;
use Flow\ETL\Runtime\Task\PipelineTask;
use Flow\ETL\Runtime\Task\Task;
use Flow\ETL\Runtime\TaskSet;
use Flow\ETL\Runtime\Worker\WorkerContext;
use Flow\ETL\Storage\FilesystemRowsStorage;
use Flow\ETL\Storage\RowsStorage;
use Flow\ETL\Values\Join\JoinType;
use Flow\ETL\Values\Rows;
use Generator;
use JsonException;
use SplObjectStorage;

use function array_map;
use function bin2hex;
use function count;
use function Flow\Types\DSL\type_instance_of;
use function max;
use function min;
use function random_bytes;

final readonly class ParallelRead
{
    public function __construct(
        private TaskLauncher $launcher,
        private RowsStorage $storage,
    ) {}

    /**
     * The returned generator never delegates: STOP must end it so its finally stops the workers and removes buckets.
     *
     * @return null|Generator<int, Rows, null|Signal, void>
     */
    public function rows(
        SplittableExtractor $source,
        FlowContext $context,
        Criteria $criteria,
        LaunchCut $prefix,
        Progress $read,
        ?RunCounts $counts = null,
    ): ?Generator {
        $stage = $prefix->stage;
        $capacity = $this->launcher->capacity();
        $storage = $this->storage instanceof Describable && $this->storage->describe() !== null ? $this->storage : null;
        $shuffleStorage = $this->storage instanceof FilesystemRowsStorage ? $this->storage : null;

        // one slot never launches: return before the broadcast side runs the right plan for nothing
        if ($capacity->slots < 2 || $storage === null || $stage !== null && $shuffleStorage === null) {
            return null;
        }

        $steps = $prefix->shipped();
        $launchProgress = $context->config->progress()->stage(StageName::parallel);
        $workerContext = WorkerContext::of($context, $launchProgress);

        if ($workerContext === null) {
            if ($steps !== [] || $stage !== null) {
                throw InvalidLogicException::because('A prefix with steps requires a describable context');
            }

            $workerContext = WorkerContext::readOnly($launchProgress);
        }
        $left = SideRead::of(
            $source,
            $criteria,
            new PipelineSteps($steps, null, $prefix->steps->stages, $prefix->steps->writes),
            $read,
        );
        $splits = $left?->splits($capacity->splitBytes);

        if ($left === null || $splits === null) {
            return null;
        }

        $target = $capacity->splitBytes(self::bytes($splits), min($capacity->slots, $capacity->maxWorkers));

        // an input under splitBytes × slots is cut again so every worker gets a split; splits() opens nothing
        if ($target < $capacity->splitBytes) {
            $splits = $left->splits($target);
        }

        if ($splits === null || count($splits) === 1) {
            return null;
        }

        $names = new BucketNames(bin2hex(random_bytes(8)));
        $partitions = $capacity->partitions(max(1, min($capacity->slots, $capacity->maxWorkers)));
        $broadcast = null;
        // the broadcast's source counts reach the run only with the launch: a fallback reads the right side again
        $broadcastCounts = new RunCounts();
        $right = null;

        // a join's right side runs once: broadcast from this process when it fits, else hashed in the same launch
        if ($stage?->join !== null) {
            $broadcastStage = $this->broadcast(
                $stage,
                $shuffleStorage,
                $names->broadcast(),
                $context,
                $prefix->routing($counts),
                $broadcastCounts,
            );
            $counts?->absorbWorkers($broadcastCounts);

            if ($broadcastStage !== null) {
                $broadcast = $names->broadcast();
                $stage = $broadcastStage;
            } else {
                $right = $this->rightSide($stage, $context);

                if ($right === null) {
                    $this->storage->remove($names->broadcast());

                    return null;
                }
            }
        }

        $rightSplits = $right?->splits($target);

        if ($right !== null && $rightSplits === null) {
            return null;
        }

        $shuffle = $stage?->shuffle;
        // a read without a shuffle hands its rows back
        $routings = $shuffle?->routings() ?? [$prefix->routing($counts)];
        // a shuffle whose rows come straight back has no wave 2: the steps after it run in the same task
        $after = $stage !== null && $shuffle !== null && !$shuffle->gathers() && $shuffle->routing->handsBack()
            ? $stage->shipped()
            : [];
        $sides = $right === null ? [$left] : [$left, $right];
        $sideSplits = $rightSplits === null ? [$splits] : [$splits, $rightSplits];
        $outputs = [];
        $staged = [];
        $tasks = [];
        $bytes = 0;

        try {
            foreach ($sides as $side => $read) {
                $readSplits = $sideSplits[$side] ?? [];
                $routing = $routings[$side] ?? throw InvalidLogicException::because('Side %d has no routing', $side);
                $outputs[$side] = [];

                foreach ($readSplits as $index => $_) {
                    $outputs[$side][$index] = $routing->output($names, $partitions, max(1, count($readSplits)), $index);
                }

                $admitted = StagedSteps::admit(
                    $read->steps->steps,
                    $side === 0 ? $after : [],
                    $names->runId,
                    count($readSplits),
                    $read->steps->stages,
                    $read->steps->writes,
                )->withRejects($read->reader, $names->runId, count($readSplits));

                if ($admitted === null) {
                    if ($broadcast !== null) {
                        $this->storage->remove($broadcast);
                    }

                    return null;
                }

                $staged[$side] = $admitted;

                $tasks = [
                    ...$tasks,
                    ...$read->tasks(
                        $side,
                        $readSplits,
                        $staged[$side],
                        $outputs[$side],
                        $shuffle,
                        $storage,
                        count($tasks),
                    ),
                ];
                $bytes += self::bytes($readSplits);
            }

            $set = TaskSet::of(
                $this->launcher,
                $workerContext->withReaders(array_map(static fn(SideRead $read) => $read->reader, $sides)),
                $tasks,
                $bytes,
                'split',
                $launchProgress,
                $context->config->clock(),
            );
        } catch (JsonException) {
            $set = null;
        }

        if ($set === null) {
            if ($broadcast !== null) {
                $this->storage->remove($broadcast);
            }

            return null;
        }

        return (
            /** @return Generator<int, Rows, null|Signal, void> */ function () use (
                $context,
                $prefix,
                $counts,
                $stage,
                $shuffle,
                $shuffleStorage,
                $workerContext,
                $partitions,
                $broadcast,
                $broadcastCounts,
                $sides,
                $staged,
                $outputs,
                $set,
                $names,
            ): Generator {
                $counts?->absorb($broadcastCounts);
                $committed = false;

                try {
                    foreach ($sides as $side) {
                        $side->read->busy();
                    }

                    try {
                        yield from $set->rows([], $outputs, $sides, $this->storage, $context, $counts);
                    } finally {
                        foreach ($sides as $side) {
                            $side->read->done();
                        }
                    }

                    // the parts of every consumed task, the failing split's included; later tasks' parts go with staging
                    foreach ($staged as $sideStaged) {
                        $sideStaged->commit($set->tasks(), $context->config->progress());
                    }

                    $committed = true;

                    if ($stage !== null && $shuffle !== null && $shuffleStorage !== null && !$set->stopped()) {
                        yield from $this->waveTwo(
                            $shuffleStorage,
                            $shuffle,
                            $stage->shipped(),
                            $stage->steps->stages,
                            $stage->steps->writes,
                            $set,
                            count($sides) > 1,
                            $workerContext,
                            $partitions,
                            $prefix->routing($counts),
                            $names,
                            $context,
                            $counts,
                        );
                    }
                } finally {
                    foreach ($outputs as $sideOutputs) {
                        foreach ($sideOutputs as $output) {
                            foreach ($output->ids() as $bucket) {
                                $this->storage->remove($bucket);
                            }
                        }
                    }

                    foreach ($shuffle?->routing->bucketsToRemove($names) ?? [] as $bucket) {
                        $this->storage->remove($bucket);
                    }

                    if ($broadcast !== null) {
                        $this->storage->remove($broadcast);
                    }

                    if (!$committed) {
                        foreach ($staged as $sideStaged) {
                            $sideStaged->discard();
                        }
                    }
                }
            }
        )();
    }

    public function broadcast(
        ShuffleLaunch $stage,
        FilesystemRowsStorage $storage,
        string $bucket,
        FlowContext $context,
        Routing $routing,
        ?RunCounts $counts = null,
    ): ?ShuffleLaunch {
        $join = type_instance_of(HashJoin::class)->assert($stage->join?->join);

        // a right join emits the unmatched build rows once per task, so it never broadcasts
        if ($join->type === JoinType::right) {
            return null;
        }

        $right = $stage->join->right;
        $root = $right->root();
        $read = $root->chain()[0]->input;

        // the right plan runs here and again in the serial fallback: only a repeatable source without a loader
        if (!$read instanceof Read || !$read->extractor()->isRepeatable()) {
            return null;
        }

        for ($pipeline = $root; $pipeline !== null; $pipeline = $pipeline->input()) {
            foreach ($pipeline->steps->steps as $step) {
                if ($step instanceof Loader) {
                    return null;
                }
            }
        }

        if (!new BroadcastSide($storage)->write(
            $join,
            $right,
            $join->config->broadcastLimit,
            $bucket,
            $context,
            $counts,
        )) {
            return null;
        }

        return new ShuffleLaunch(
            new Shuffle($routing, [new BroadcastJoin($join, $bucket, $storage)]),
            $stage->steps,
            $stage->localLimit,
        );
    }

    public function rightSide(ShuffleLaunch $stage, FlowContext $context): ?SideRead
    {
        if ($stage->shuffle === null || $stage->join === null) {
            return null;
        }

        $read = $stage->join->right->root()->input;
        $planned = $stage->join->right->root()->read;
        $extractor = $read instanceof Read ? $read->extractor() : null;
        $prefix = $context->config->launcher() === $this->launcher
            ? LaunchCut::of($stage->join->right, $context)
            : null;

        if (
            !$read instanceof Read
            || $planned === null
            || !$extractor instanceof SplittableExtractor
            || $prefix === null
            || $prefix->stage !== null
            || $prefix->localLimit !== null
            || !$prefix->rest->isEmpty()
            || $prefix->consumed !== 1
            || WorkerContext::of($context) === null
        ) {
            return null;
        }

        foreach ($prefix->steps->steps as $step) {
            if ($step instanceof Loader) {
                return null;
            }
        }

        $reader = $extractor->reader();

        // a reject loader is a loader of the right side too
        if ($reader instanceof CorruptedRecordsRouter && $reader->corruptedRecordsLoader() !== null) {
            return null;
        }

        return SideRead::of($extractor, $read->criteria(), $prefix->steps, $planned);
    }

    /**
     * Runs whatever the worker count: its input exists only in the buckets.
     *
     * @param list<JoinStep|Loader|Processor|BranchPipeline|TransactionGroup|Transformer> $after
     * @param null|SplObjectStorage<Loader|Transformer, Progress> $plannedStages
     * @param null|SplObjectStorage<Loader, Progress> $plannedWrites
     * @param int<1, max> $partitions
     *
     * @return Generator<int, Rows, null|Signal, void>
     */
    public function waveTwo(
        FilesystemRowsStorage $shuffleStorage,
        Shuffle $shuffle,
        array $after,
        ?SplObjectStorage $plannedStages,
        ?SplObjectStorage $plannedWrites,
        TaskSet $wave,
        bool $twoSided,
        WorkerContext $workerContext,
        int $partitions,
        Routing $routing,
        BucketNames $names,
        FlowContext $context,
        ?RunCounts $counts,
    ): Generator {
        // a single routing hands its rows back in wave 1
        if ($shuffle->routing->handsBack() || $wave->written(0) === [] && $wave->written(1) === []) {
            return;
        }

        $inputs = $shuffle->inputs(
            $twoSided ? [$wave->written(0), $wave->written(1)] : [$wave->written(0)],
            $partitions,
            $names,
            $shuffleStorage,
            $context,
        );

        $staged = StagedSteps::admit($after, [], $names->runId, count($inputs), $plannedStages, $plannedWrites);
        $outputs = [];
        $tasks = [];

        foreach ($inputs as $index => $input) {
            $outputs[$index] = $routing->output($names, $partitions, max(1, count($inputs)), $index);
            $taskSteps = $staged->forTask($index);
            $tasks[] = Task::of(
                new PipelineTask(
                    $input,
                    new PipelineSteps([...$shuffle->reduce, ...$taskSteps->steps], null, null, $taskSteps->writes),
                    $outputs[$index],
                    $shuffleStorage,
                    // a bucket input never reads a source: wave two has no read entry to count into
                    new VoidProgress(),
                ),
                $index,
            );
        }

        $committed = false;
        // no bucket still commits: an Overwrite after the shuffle replaces the old parts with none
        $set = $tasks === []
            ? null
            : TaskSet::launch(
                $this->launcher,
                $workerContext,
                $tasks,
                max(1, min($wave->workers(), count($tasks))),
                'bucket',
                $context->config->progress()->stage(StageName::parallel),
                $context->config->clock(),
            );

        try {
            // the split step's line stays open while its second wave works, as a serial step's does while it emits
            if ($set !== null) {
                $shuffle->progress->busy();
            }

            yield from $set?->rows($inputs, [$outputs], [], $shuffleStorage, $context, $counts) ?? [];

            $shuffle->progress->done();
            $staged->commit($set?->tasks() ?? [], $context->config->progress());

            $committed = true;
        } finally {
            foreach ($outputs as $output) {
                foreach ($output->ids() as $bucket) {
                    $shuffleStorage->remove($bucket);
                }
            }

            if (!$committed) {
                $staged->discard();
            }
        }
    }

    /**
     * @param list<Split> $splits
     *
     * @return int<0, max>
     */
    public static function bytes(array $splits): int
    {
        $bytes = 0;

        foreach ($splits as $split) {
            $bytes += $split->bytes();
        }

        return max(0, $bytes);
    }
}
