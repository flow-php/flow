<?php

declare(strict_types=1);

namespace Flow\ETL\Runtime\Read;

use Flow\ETL\Kernels\HashJoin\NullKeyFilter;
use Flow\ETL\Operators\Join\HashJoin;
use Flow\ETL\Planning\Physical\PhysicalPlan;
use Flow\ETL\Runtime\Executor\RunCounts;
use Flow\ETL\Runtime\FlowContext;
use Flow\ETL\Storage\FilesystemRowsStorage;
use Flow\ETL\Values\Memory\BoundedRead;
use Flow\ETL\Values\Memory\MemoryBudget;
use Flow\ETL\Values\Memory\Unit;

final readonly class BroadcastSide
{
    public function __construct(
        private FilesystemRowsStorage $storage,
    ) {}

    /**
     * An abandoned read is counted again by whoever reads it next, so only a fitting read counts its rows.
     */
    public function write(
        HashJoin $join,
        PhysicalPlan $right,
        Unit $limit,
        string $bucket,
        FlowContext $context,
        ?RunCounts $counts = null,
    ): bool {
        $heartbeat = $context->config->heartbeat();
        $readBefore = $heartbeat?->rowsRead() ?? 0;
        $attempt = new RunCounts();
        $rows = $context->config->executor()->executePlan($right, $context, $attempt);
        $keys = $join->expression->keys();
        $filtered = $keys === null ? $rows : new NullKeyFilter($keys->right)->rows($rows);
        // the budget starts on the first batch, so the source's set-up and its nested launch do not count as the side
        $filtered->valid();
        [$read, $fits] = new BoundedRead(MemoryBudget::of($context->backend(), $limit))->read($filtered);

        // released outside the read: a nested launch reports its last rows when its generator is destroyed
        unset($filtered, $rows);

        if (!$fits) {
            $counts?->absorbWorkers($attempt);

            if ($heartbeat !== null) {
                $heartbeat->unread($heartbeat->rowsRead() - $readBefore);
            }

            return false;
        }

        foreach ($read as $batch) {
            if (!$batch->isEmpty()) {
                $this->storage->append($bucket, $batch);
            }
        }

        $this->storage->close($bucket);
        $counts?->absorb($attempt);

        return true;
    }
}
