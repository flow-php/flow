<?php

declare(strict_types=1);

namespace Flow\ETL\Tests\Mother;

use Flow\ETL\Foundation\ProgressUnit;
use Flow\ETL\Foundation\StageName;
use Flow\ETL\Foundation\StageProgress;

final class StageProgressMother
{
    public static function sort(int $count, float $started = 0.0, ?float $ended = null): StageProgress
    {
        return new StageProgress(7, StageName::sort, ProgressUnit::rows, null, $count, null, $started, $ended);
    }
}
