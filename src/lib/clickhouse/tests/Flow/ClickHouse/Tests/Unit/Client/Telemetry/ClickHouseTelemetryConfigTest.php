<?php

declare(strict_types=1);

namespace Flow\ClickHouse\Tests\Unit\Client\Telemetry;

use Flow\Telemetry\Provider\Clock\SystemClock;
use PHPUnit\Framework\TestCase;

use function Flow\ClickHouse\DSL\clickhouse_telemetry_config;
use function Flow\ClickHouse\DSL\clickhouse_telemetry_options;
use function Flow\Telemetry\DSL\resource;
use function Flow\Telemetry\DSL\telemetry;

final class ClickHouseTelemetryConfigTest extends TestCase
{
    public function test_config_with_custom_options(): void
    {
        $clock = new SystemClock();
        $telemetry = telemetry(resource());
        $options = clickhouse_telemetry_options(traceQueries: false, collectMetrics: false, logQueries: true);
        $config = clickhouse_telemetry_config($telemetry, $clock, $options);

        static::assertSame($telemetry, $config->telemetry);
        static::assertSame($clock, $config->clock);
        static::assertSame($options, $config->options);
    }

    public function test_config_with_default_options(): void
    {
        $clock = new SystemClock();
        $telemetry = telemetry(resource());
        $config = clickhouse_telemetry_config($telemetry, $clock);

        static::assertSame($telemetry, $config->telemetry);
        static::assertSame($clock, $config->clock);
        static::assertEquals(clickhouse_telemetry_options(), $config->options);
    }
}
