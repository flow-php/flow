<?php

declare(strict_types=1);

namespace Flow\ETL\Tests\Mother;

use Flow\ETL\Foundation\StageProgress;
use Flow\ETL\Runtime\Heartbeat\Pulse;

final class PulseMother
{
    /**
     * @param list<StageProgress> $stages
     */
    public static function of(
        int $rows,
        array $stages = [],
        int $memory = 0,
        int $peak = 0,
        int $beat = 1,
        float $elapsed = 1.0,
    ): Pulse {
        return new Pulse($beat, $elapsed, $rows, $stages, $memory, $peak, 0.0);
    }
}
