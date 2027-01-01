<?php

declare(strict_types=1);

namespace Flow\ETL\Runtime\Shuffle;

use Flow\ETL\Foundation\Describe\Describable;
use Flow\ETL\Operators\Join\HashJoin;
use Flow\ETL\Runtime\FlowContext;
use Flow\ETL\Runtime\Task\TaskInput;
use Flow\ETL\Runtime\Task\TaskOutput;
use Flow\ETL\Storage\FilesystemRowsStorage;

interface Routing extends Describable
{
    /**
     * @return list<string>
     */
    public function bucketsToRemove(BucketNames $names): array;

    public function handsBack(): bool;

    /**
     * @param int<1, max> $partitions
     * @param int<1, max> $splits
     * @param int<0, max> $split
     */
    public function output(BucketNames $names, int $partitions, int $splits, int $split): TaskOutput;

    /**
     * @param list<array<int, array<array-key, mixed>>> $written per side, split index => normalized task output
     * @param int<1, max> $partitions
     *
     * @return list<TaskInput>
     */
    public function inputs(
        array $written,
        int $partitions,
        BucketNames $names,
        FilesystemRowsStorage $storage,
        FlowContext $context,
        ?HashJoin $join = null,
    ): array;
}
