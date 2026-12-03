<?php

declare(strict_types=1);

namespace Flow\ETL\Tests\Unit\Values\Column\Physical;

use DateInterval;
use Flow\ETL\Values\Column\Physical\TimePhysical;
use Flow\Types\Exception\CastingException;
use PHPUnit\Framework\TestCase;

use function array_map;
use function Flow\Types\DSL\type_instance_of;
use function Flow\Types\DSL\type_list;

final class TimePhysicalTest extends TestCase
{
    public function test_microseconds_of_the_duration(): void
    {
        $interval = new DateInterval('P1DT2H3M4S');
        $interval->f = 0.5;

        static::assertSame(93_784_500_000, new TimePhysical()->toPhysical($interval));

        $interval->invert = 1;

        static::assertSame(-93_784_500_000, new TimePhysical()->toPhysical($interval));
    }

    public function test_a_fraction_rounds_to_the_nearest_microsecond(): void
    {
        $interval = new DateInterval('PT0S');
        $interval->f = 0.000_123;

        static::assertSame(123, new TimePhysical()->toPhysical($interval));
    }

    public function test_reads_back_hours_minutes_seconds_and_fraction(): void
    {
        $physical = new TimePhysical();
        $intervals = type_list(type_instance_of(DateInterval::class))->assert([
            $physical->fromPhysical(-93_784_500_000),
            $physical->fromPhysicalAll([-93_784_500_000, null])[0],
        ]);

        foreach ($intervals as $interval) {
            static::assertSame([0, 26, 3, 4, 0.5, 1], [
                $interval->d,
                $interval->h,
                $interval->i,
                $interval->s,
                $interval->f,
                $interval->invert,
            ]);
        }

        static::assertNull($physical->fromPhysicalAll([-93_784_500_000, null])[1]);
    }

    public function test_reads_back_each_unit_at_its_boundary(): void
    {
        $physical = new TimePhysical();
        $parts = static fn(mixed $interval): array => [
            type_instance_of(DateInterval::class)->assert($interval)->h,
            type_instance_of(DateInterval::class)->assert($interval)->i,
            type_instance_of(DateInterval::class)->assert($interval)->s,
            type_instance_of(DateInterval::class)->assert($interval)->f,
            type_instance_of(DateInterval::class)->assert($interval)->invert,
        ];
        $expected = [
            [0, 59, 59, 0.999_999, 0],
            [0, 1,  0,  0.0,       0],
            [0, 0,  0,  0.0,       0],
        ];

        static::assertSame($expected, array_map($parts, [
            $physical->fromPhysical(3_599_999_999),
            $physical->fromPhysical(60_000_000),
            $physical->fromPhysical(0),
        ]));
        static::assertSame(
            [null, ...$expected],
            array_map(
                static fn(mixed $interval): ?array => $interval === null ? null : $parts($interval),
                $physical->fromPhysicalAll([null, 3_599_999_999, 60_000_000, 0]),
            ),
        );
    }

    public function test_refuses_months(): void
    {
        $this->expectException(CastingException::class);
        $this->expectExceptionMessageIsOrContains(
            "Relative DateInterval (with months/years) can't be stored in a time column",
        );

        new TimePhysical()->toPhysical(new DateInterval('P1Y'));
    }

    public function test_refuses_a_duration_outside_the_microsecond_range(): void
    {
        $this->expectException(CastingException::class);
        $this->expectExceptionMessageIsOrContains('outside the microsecond range of a time column');

        $interval = new DateInterval('PT0S');
        $interval->s = 9_223_372_036_855;

        new TimePhysical()->toPhysical($interval);
    }
}
