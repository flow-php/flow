<?php

declare(strict_types=1);

namespace Flow\ClickHouse\Client\Telemetry;

use Flow\Telemetry\Telemetry;
use Psr\Clock\ClockInterface;

final readonly class ClickHouseTelemetryConfig
{
    public function __construct(
        public Telemetry $telemetry,
        public ClockInterface $clock,
        public ClickHouseTelemetryOptions $options = new ClickHouseTelemetryOptions(),
    ) {}
}
