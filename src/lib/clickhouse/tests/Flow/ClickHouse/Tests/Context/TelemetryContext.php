<?php

declare(strict_types=1);

namespace Flow\ClickHouse\Tests\Context;

use Flow\ClickHouse\Client\Telemetry\ClickHouseTelemetryConfig;
use Flow\ClickHouse\Client\Telemetry\ClickHouseTelemetryOptions;
use Flow\Telemetry\Context\Context;
use Flow\Telemetry\Logger\LogEntry;
use Flow\Telemetry\Meter\Metric;
use Flow\Telemetry\Provider\Clock\SystemClock;
use Flow\Telemetry\Provider\Memory\MemoryLogProcessor;
use Flow\Telemetry\Provider\Memory\MemoryMetricProcessor;
use Flow\Telemetry\Provider\Memory\MemorySpanProcessor;
use Flow\Telemetry\Telemetry;
use Flow\Telemetry\Tracer\Sampler\AlwaysOnSampler;
use Flow\Telemetry\Tracer\Sampler\SuppressingSampler;
use Flow\Telemetry\Tracer\Span;

use function Flow\ClickHouse\DSL\clickhouse_telemetry_config;
use function Flow\Telemetry\DSL\logger_provider;
use function Flow\Telemetry\DSL\memory_context_storage;
use function Flow\Telemetry\DSL\memory_log_processor;
use function Flow\Telemetry\DSL\memory_metric_processor;
use function Flow\Telemetry\DSL\memory_span_processor;
use function Flow\Telemetry\DSL\meter_provider;
use function Flow\Telemetry\DSL\resource;
use function Flow\Telemetry\DSL\telemetry;
use function Flow\Telemetry\DSL\tracer_provider;
use function Flow\Telemetry\DSL\void_exporter;

final readonly class TelemetryContext
{
    private MemoryLogProcessor $logs;

    private MemoryMetricProcessor $metrics;

    private MemorySpanProcessor $spans;

    private Telemetry $telemetry;

    public function __construct(?Context $context = null)
    {
        $clock = new SystemClock();
        $storage = memory_context_storage($context);
        $this->logs = memory_log_processor(void_exporter());
        $this->metrics = memory_metric_processor(void_exporter());
        $this->spans = memory_span_processor(void_exporter());
        $this->telemetry = telemetry(
            resource(),
            tracer_provider($this->spans, $clock, $storage, new SuppressingSampler(new AlwaysOnSampler())),
            meter_provider($this->metrics, $clock),
            logger_provider($this->logs, $clock, $storage),
        );
    }

    public function config(
        ClickHouseTelemetryOptions $options = new ClickHouseTelemetryOptions(),
    ): ClickHouseTelemetryConfig {
        return clickhouse_telemetry_config($this->telemetry, new SystemClock(), $options);
    }

    /**
     * @return array<LogEntry>
     */
    public function logs(): array
    {
        return $this->logs->entries();
    }

    /**
     * @return array<Metric>
     */
    public function metrics(string $name): array
    {
        foreach ($this->telemetry->meter('flow_php_clickhouse')->collect() as $metric) {
            $this->metrics->process($metric);
        }

        return $this->metrics->metricsWithName($name);
    }

    /**
     * @return array<Span>
     */
    public function spans(): array
    {
        return $this->spans->endedSpans();
    }

    /**
     * @return array<Span>
     */
    public function startedSpans(): array
    {
        return $this->spans->startedSpans();
    }
}
