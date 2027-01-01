<?php

declare(strict_types=1);

namespace Flow\ETL\Tests\Double;

use Flow\ETL\Runtime\Heartbeat\Heartbeat;
use Flow\ETL\Runtime\Heartbeat\Pulse;
use RuntimeException;

final class FailingHeartbeat implements Heartbeat
{
    public int $beats = 0;

    public function beat(Pulse $pulse): void
    {
        $this->beats++;

        throw new RuntimeException('heartbeat failed');
    }
}
