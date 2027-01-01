<?php

declare(strict_types=1);

namespace Flow\ETL\Runtime\Read;

use Flow\ETL\Foundation\Describe\Describable;
use Flow\ETL\Foundation\Describe\Description;
use Flow\ETL\Foundation\Progress;
use Flow\ETL\IO\Extractor\Criteria;
use Flow\ETL\IO\Extractor\File\FileSplit;
use Flow\ETL\IO\Extractor\Reader;
use Flow\ETL\IO\Extractor\SplittableExtractor;
use Flow\ETL\Planning\Physical\PipelineSteps;
use Flow\ETL\Runtime\Shuffle\Shuffle;
use Flow\ETL\Runtime\Task\PipelineTask;
use Flow\ETL\Runtime\Task\SplitInput;
use Flow\ETL\Runtime\Task\Task;
use Flow\ETL\Runtime\Task\TaskOutput;
use Flow\ETL\Storage\RowsStorage;
use JsonException;

final readonly class SideRead
{
    /**
     * @param PipelineSteps $steps FileLoaders not yet staged
     */
    public function __construct(
        public SplittableExtractor $source,
        public Reader&Describable $reader,
        public Criteria $criteria,
        public PipelineSteps $steps,
        public Progress $read,
    ) {}

    public static function of(
        SplittableExtractor $source,
        Criteria $criteria,
        PipelineSteps $steps,
        Progress $read,
    ): ?self {
        $reader = $source->reader();

        if (
            !$reader instanceof Describable
            || $reader->describe() === null
            || $criteria->conjuncts !== []
            && Description::composeData(['conjuncts' => $criteria->conjuncts], self::class) === null
        ) {
            return null;
        }

        return new self($source, $reader, $criteria, $steps, $read);
    }

    /**
     * A Reader scans only FileSplits.
     *
     * @param int<1, max> $target
     *
     * @return null|list<FileSplit>
     */
    public function splits(int $target): ?array
    {
        $splits = [];

        foreach ($this->source->splits($this->criteria, $target) as $split) {
            if (!$split instanceof FileSplit) {
                return null;
            }

            $splits[] = $split;
        }

        return $splits;
    }

    /**
     * @param int<0, max> $key this read's position in the launch context's readers
     * @param list<FileSplit> $splits
     * @param array<int, TaskOutput> $outputs split index => output
     *
     * @throws JsonException
     *
     * @return list<Task> indexed $offset + the split's index
     */
    public function tasks(
        int $key,
        array $splits,
        StagedSteps $staged,
        array $outputs,
        ?Shuffle $map,
        RowsStorage&Describable $storage,
        int $offset,
    ): array {
        $tasks = [];

        foreach ($splits as $index => $split) {
            $tasks[] = Task::of(
                new PipelineTask(
                    new SplitInput(
                        $key,
                        $split,
                        $staged->rejectsForTask($this->reader, $index),
                        $this->criteria->limit,
                        $this->criteria->conjuncts,
                        $this->criteria->columns,
                    ),
                    $staged->forTask($index, $map->map ?? []),
                    $outputs[$index],
                    $storage,
                    $this->read,
                ),
                $offset + $index,
            );
        }

        return $tasks;
    }
}
