<?php

declare(strict_types=1);

namespace Flow\ETL\Tests\Double;

use Flow\ETL\Foundation\Progress;
use Flow\ETL\IO\Extractor\Criteria;
use Flow\ETL\IO\Extractor\SplittableExtractor;
use Flow\ETL\IO\Inference\Sniffer;
use Flow\ETL\Planning\Physical\PhysicalPlan;
use Flow\ETL\Runtime\Executor\RunCounts;
use Flow\ETL\Runtime\FlowContext;
use Flow\ETL\Runtime\Launcher\Launch;
use Flow\ETL\Runtime\Launcher\Launcher;

final readonly class WorkerPeakLauncher implements Launcher
{
    public function __construct(
        private int $pid,
        private int $peakBytes,
    ) {}

    public function read(
        PhysicalPlan $plan,
        SplittableExtractor $source,
        Criteria $criteria,
        FlowContext $context,
        ?RunCounts $counts = null,
    ): ?Launch {
        $counts?->worker($this->pid, $this->peakBytes);

        return null;
    }

    public function sniff(Sniffer $sniffer, int $units, Progress $progress): ?array
    {
        return null;
    }
}
