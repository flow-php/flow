<?php

declare(strict_types=1);

namespace Flow\ETL\Tests\Double;

use Flow\ETL\Foundation\Progress;
use Flow\ETL\Foundation\ProgressUnit;
use Flow\ETL\Foundation\StageName;
use Flow\ETL\Foundation\StageProgress;
use Flow\ETL\IO\Extractor\Criteria;
use Flow\ETL\IO\Extractor\Signal;
use Flow\ETL\IO\Extractor\SplittableExtractor;
use Flow\ETL\IO\Inference\Sniffer;
use Flow\ETL\Planning\Physical\PhysicalPlan;
use Flow\ETL\Planning\Physical\PipelineSteps;
use Flow\ETL\Runtime\Executor\RunCounts;
use Flow\ETL\Runtime\FlowContext;
use Flow\ETL\Runtime\Launcher\Launch;
use Flow\ETL\Runtime\Launcher\Launcher;
use Flow\ETL\Values\Rows;
use Generator;

final readonly class EndsOnReleaseLauncher implements Launcher
{
    /**
     * @param int<1, max> $batches
     */
    public function __construct(
        private Rows $batch,
        private int $batches,
    ) {}

    public function read(
        PhysicalPlan $plan,
        SplittableExtractor $source,
        Criteria $criteria,
        FlowContext $context,
        ?RunCounts $counts = null,
    ): Launch {
        return new Launch(1, new PipelineSteps(), $this->rows($context));
    }

    public function sniff(Sniffer $sniffer, int $units, Progress $progress): ?array
    {
        return null;
    }

    /**
     * @return Generator<int, Rows, null|Signal, void>
     */
    public function rows(FlowContext $context): Generator
    {
        $yielded = 0;

        try {
            for ($batch = 0; $batch < $this->batches; $batch++) {
                $yielded += $this->batch->count();

                yield $this->batch;
            }
        } finally {
            $context
                ->config
                ->heartbeat()
                ?->stage(StageName::parallel)
                ->ended(
                    $yielded,
                    [new StageProgress(null, StageName::read, ProgressUnit::rows, null, $yielded, null, 0.0, 0.0)],
                    0,
                    0,
                );
        }
    }
}
