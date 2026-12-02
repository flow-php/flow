<?php

declare(strict_types=1);

namespace Flow\Telemetry\Tests\Unit\Provider\Console;

use DateTimeImmutable;
use Flow\Telemetry\Attributes;
use Flow\Telemetry\Exporter\Exporter;
use Flow\Telemetry\Logger\Severity;
use Flow\Telemetry\Meter\Metric;
use Flow\Telemetry\Meter\MetricType;
use Flow\Telemetry\Provider\Console\ConsoleExporter;
use Flow\Telemetry\Provider\Console\ConsoleLogOptions;
use Flow\Telemetry\Signal\Signals;
use Flow\Telemetry\Tests\Mother\InstrumentationScopeMother;
use Flow\Telemetry\Tests\Mother\LogEntryMother;
use Flow\Telemetry\Tests\Mother\MetricMother;
use Flow\Telemetry\Tests\Mother\ResourceMother;
use Flow\Telemetry\Tests\Mother\SpanMother;
use Flow\Telemetry\Tracer\SpanKind;
use Flow\Telemetry\Tracer\SpanStatus;
use PHPUnit\Framework\Attributes\TestWith;
use PHPUnit\Framework\TestCase;

use function fopen;
use function rewind;
use function stream_get_contents;
use function substr_count;

final class ConsoleExporterTest extends TestCase
{
    public function test_export_empty_logs_writes_nothing(): void
    {
        $stream = fopen('php://memory', 'rwb');
        static::assertIsResource($stream);

        $exporter = new ConsoleExporter(colors: false, outputStream: $stream);

        static::assertTrue($exporter->export(Signals::logs([])));

        rewind($stream);
        static::assertSame('', stream_get_contents($stream));
    }

    public function test_export_empty_metrics_writes_nothing(): void
    {
        $stream = fopen('php://memory', 'rwb');
        static::assertIsResource($stream);

        $exporter = new ConsoleExporter(colors: false, outputStream: $stream);

        static::assertTrue($exporter->export(Signals::metrics([])));

        rewind($stream);
        static::assertSame('', stream_get_contents($stream));
    }

    public function test_export_empty_traces_writes_nothing(): void
    {
        $stream = fopen('php://memory', 'rwb');
        static::assertIsResource($stream);

        $exporter = new ConsoleExporter(colors: false, outputStream: $stream);

        static::assertTrue($exporter->export(Signals::traces([])));

        rewind($stream);
        static::assertSame('', stream_get_contents($stream));
    }

    public function test_export_logs_writes_logs_section(): void
    {
        $stream = fopen('php://memory', 'rwb');
        static::assertIsResource($stream);

        $exporter = new ConsoleExporter(colors: false, outputStream: $stream);
        $exporter->export(Signals::logs([LogEntryMother::create('Hello world', Severity::INFO)]));

        rewind($stream);
        $output = (string) stream_get_contents($stream);

        static::assertStringContainsString('LOGS', $output);
        static::assertStringContainsString('Hello world', $output);
    }

    public function test_export_metrics_writes_metrics_section(): void
    {
        $stream = fopen('php://memory', 'rwb');
        static::assertIsResource($stream);

        $metric = new Metric(
            name: 'requests.total',
            type: MetricType::COUNTER,
            value: 42,
            attributes: Attributes::empty(),
            timestamp: new DateTimeImmutable(),
            resource: ResourceMother::default(),
            scope: InstrumentationScopeMother::default(),
        );

        $exporter = new ConsoleExporter(colors: false, outputStream: $stream);
        $exporter->export(Signals::metrics([$metric]));

        rewind($stream);
        $output = (string) stream_get_contents($stream);

        static::assertStringContainsString('METRICS', $output);
        static::assertStringContainsString('requests.total', $output);
    }

    public function test_export_traces_writes_span_section(): void
    {
        $stream = fopen('php://memory', 'rwb');
        static::assertIsResource($stream);

        $span = SpanMother::deterministic('test-operation', SpanKind::SERVER)->setStatus(SpanStatus::ok())->end(
            new DateTimeImmutable('2024-01-15T10:30:00.150000+00:00'),
        );

        $exporter = new ConsoleExporter(colors: false, outputStream: $stream);
        $exporter->export(Signals::traces([$span]));

        rewind($stream);
        $output = (string) stream_get_contents($stream);

        static::assertStringContainsString('SPAN: test-operation', $output);
    }

    #[TestWith(['v7.4.24'])]
    #[TestWith(['4.5.0'])]
    #[TestWith(['unknown'])]
    public function test_versions_are_printed_as_reported(string $version): void
    {
        $stream = fopen('php://memory', 'rwb');
        static::assertIsResource($stream);

        $scope = InstrumentationScopeMother::named('checkout', $version);
        $resource = ResourceMother::with(['service.name' => 'shop', 'service.version' => $version]);

        $exporter = new ConsoleExporter(
            colors: false,
            outputStream: $stream,
            logOptions: new ConsoleLogOptions(showResourceAttributes: false),
        );
        $exporter->export(Signals::logs([LogEntryMother::scoped($scope, $resource)]));
        $exporter->export(Signals::metrics([MetricMother::scoped($scope, $resource)]));
        $exporter->export(Signals::traces([
            SpanMother::scoped($scope, $resource)->end(new DateTimeImmutable('2024-01-15T10:30:00.150000+00:00')),
        ]));

        rewind($stream);
        $output = (string) stream_get_contents($stream);

        static::assertSame(3, substr_count($output, 'Scope: checkout ' . $version));
        static::assertStringContainsString('shop ' . $version, $output);
    }

    public function test_implements_exporter(): void
    {
        $stream = fopen('php://memory', 'rwb');
        static::assertIsResource($stream);

        static::assertInstanceOf(Exporter::class, new ConsoleExporter(colors: false, outputStream: $stream));
    }

    public function test_shutdown_is_noop(): void
    {
        $stream = fopen('php://memory', 'rwb');
        static::assertIsResource($stream);

        $exporter = new ConsoleExporter(colors: false, outputStream: $stream);
        $exporter->shutdown();

        $this->addToAssertionCount(1);
    }
}
