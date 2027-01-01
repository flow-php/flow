<?php

declare(strict_types=1);

namespace Flow\ETL\Tests\Mother;

use Flow\ETL\Foundation\Exception\InvalidLogicException;
use Flow\ETL\IO\Extractor;
use Flow\ETL\IO\Loader;
use Flow\ETL\Operators\Processor;
use Flow\ETL\Operators\Transformer;
use Flow\ETL\Planning\Physical\JoinStep;
use Flow\ETL\Planning\Physical\PhysicalPlan;
use Flow\ETL\Planning\Physical\TransactionGroup;
use Flow\ETL\Runtime\Launcher\LaunchCut;

use function array_values;

final class LaunchCutMother
{
    public static function cut(PhysicalPlan $plan): LaunchCut
    {
        return (
            LaunchCut::leaf($plan) ?? throw InvalidLogicException::because(
                'A prefix requires a SplittableExtractor read with no offset',
            )
        );
    }

    public static function of(
        Extractor $source,
        JoinStep|Loader|Processor|TransactionGroup|Transformer ...$steps,
    ): LaunchCut {
        return self::cut(PipelinesMother::plan(array_values($steps), $source));
    }

    public static function countingOnly(Extractor $source, Loader|Processor|Transformer ...$steps): LaunchCut
    {
        return self::cut(PipelinesMother::plan(array_values($steps), $source, countsOnly: true));
    }

    public static function readOnly(Extractor $source): LaunchCut
    {
        return self::of($source);
    }
}
