<?php

declare(strict_types=1);

namespace Flow\Website\Service;

use Flow\ETL\API\Config\ConfigBuilder;
use Flow\Filesystem\Filesystem;
use Flow\Telemetry\Provider\Clock\SystemClock;
use Flow\Telemetry\Telemetry;

use function Flow\ETL\DSL\config_builder;
use function Flow\ETL\DSL\telemetry_options;
use function Flow\Filesystem\DSL\filesystem_telemetry_config;
use function Flow\Filesystem\DSL\filesystem_telemetry_options;
use function Flow\Filesystem\DSL\native_local_filesystem;
use function Flow\Filesystem\DSL\traceable_filesystem;

final readonly class FlowConfigFactory
{
    public function __construct(
        private Telemetry $telemetry,
    ) {}

    /**
     * Create a ConfigBuilder with telemetry pre-configured.
     */
    public function configBuilder(string $name): ConfigBuilder
    {
        return config_builder()
            ->name($name)
            ->withTelemetry(
                $this->telemetry,
                telemetry_options()->collectMetrics()->traceLoading()->traceCache()->traceTransformations(),
            );
    }

    public function filesystem(): Filesystem
    {
        return traceable_filesystem(native_local_filesystem(), filesystem_telemetry_config(
            $this->telemetry,
            new SystemClock(),
            filesystem_telemetry_options()->collectMetrics()->traceStreams(),
        ));
    }

    public function telemetry(): Telemetry
    {
        return $this->telemetry;
    }
}
