<?php

declare(strict_types=1);

namespace Flow\Telemetry\Tests\Mother;

use DateTimeImmutable;
use Flow\Telemetry\Context\SpanId;
use Flow\Telemetry\Context\TraceId;
use Flow\Telemetry\InstrumentationScope;
use Flow\Telemetry\Resource;
use Flow\Telemetry\Tracer\Span;
use Flow\Telemetry\Tracer\SpanContext;
use Flow\Telemetry\Tracer\SpanKind;

final class SpanMother
{
    public static function create(
        string $name = 'test-span',
        ?TraceId $traceId = null,
        ?SpanId $spanId = null,
        ?SpanId $parentSpanId = null,
        SpanKind $kind = SpanKind::INTERNAL,
        ?DateTimeImmutable $startTime = null,
    ): Span {
        return new Span(
            $name,
            SpanContext::create($traceId ?? TraceId::generate(), $spanId ?? SpanId::generate(), $parentSpanId),
            $kind,
            $startTime ?? new DateTimeImmutable(),
            ResourceMother::default(),
            new InstrumentationScope('test', '1.0.0'),
        );
    }

    public static function deterministic(string $name = 'test-operation', SpanKind $kind = SpanKind::SERVER): Span
    {
        return new Span(
            $name,
            SpanContext::create(
                TraceId::fromHex('0123456789abcdef0123456789abcdef'),
                SpanId::fromHex('0123456789abcdef'),
                SpanId::fromHex('fedcba9876543210'),
            ),
            $kind,
            new DateTimeImmutable('2024-01-15T10:30:00.000000+00:00'),
            ResourceMother::full(),
            InstrumentationScopeMother::default(),
        );
    }

    public static function scoped(InstrumentationScope $scope, Resource $resource): Span
    {
        return new Span(
            'test-operation',
            SpanContext::create(
                TraceId::fromHex('0123456789abcdef0123456789abcdef'),
                SpanId::fromHex('0123456789abcdef'),
            ),
            SpanKind::INTERNAL,
            new DateTimeImmutable('2024-01-15T10:30:00.000000+00:00'),
            $resource,
            $scope,
        );
    }

    public static function withName(string $name): Span
    {
        return self::create($name);
    }

    public static function withTraceId(TraceId $traceId): Span
    {
        return self::create('test-span', $traceId);
    }
}
