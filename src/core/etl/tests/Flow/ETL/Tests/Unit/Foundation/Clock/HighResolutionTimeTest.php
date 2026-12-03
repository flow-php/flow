<?php

declare(strict_types=1);

namespace Flow\ETL\Tests\Unit\Foundation\Clock;

use Flow\ETL\Foundation\Clock\HighResolutionTime;
use Flow\ETL\Foundation\Exception\InvalidArgumentException;
use Flow\ETL\Tests\FlowTestCase;
use PHPUnit\Framework\Attributes\TestWith;

final class HighResolutionTimeTest extends FlowTestCase
{
    public function test_constructor_initializes_correctly(): void
    {
        $time = new HighResolutionTime(123, 456789000);

        static::assertSame([123, 456789000], $time->toArray());
        static::assertEquals(123.456789, $time->toSeconds());
    }

    public function test_diff_when_nanoseconds_need_adjustment(): void
    {
        $t1 = new HighResolutionTime(10, 500000000); // 10.5s
        $t2 = new HighResolutionTime(10, 300000000); // 10.3s

        $diff = $t1->diff($t2);

        // 10.3s - 10.5s = -0.2s => [-1, 800000000]
        static::assertSame([-1, 800000000], $diff->toArray());
        static::assertEqualsWithDelta(-0.2, $diff->toSeconds(), 1e-9);
    }

    public function test_diff_with_no_difference(): void
    {
        $t1 = new HighResolutionTime(10, 500000000);
        $diff = $t1->diff($t1);

        static::assertSame([0, 0], $diff->toArray());
        static::assertEquals(0.0, $diff->toSeconds());
    }

    public function test_diff_with_positive_difference(): void
    {
        $t1 = new HighResolutionTime(10, 500000000); // 10.5s
        $t2 = new HighResolutionTime(12, 100000000); // 12.1s

        $diff = $t1->diff($t2);

        // We expect 1.6s difference
        static::assertSame([1, 600000000], $diff->toArray());
        static::assertEqualsWithDelta(1.6, $diff->toSeconds(), 1e-9);
    }

    public function test_now_creates_current_time_instance(): void
    {
        $time = HighResolutionTime::now();
        static::assertInstanceOf(HighResolutionTime::class, $time);
    }

    public function test_now_reads_the_monotonic_clock_into_seconds_and_nanoseconds(): void
    {
        $before = hrtime(true);
        $now = HighResolutionTime::now()->toNanoseconds();
        $after = hrtime(true);

        static::assertGreaterThanOrEqual($before, $now);
        static::assertLessThanOrEqual($after, $now);
    }

    public function test_to_string_shows_every_nanosecond_by_default(): void
    {
        static::assertSame('1.123456789s', new HighResolutionTime(1, 123456789)->toString());
    }

    public function test_to_formatted_string_removes_trailing_zeroes(): void
    {
        // 5.250000000 => should display as "5.25"
        $time = new HighResolutionTime(5, 250000000);
        static::assertSame('5.25s', $time->toString());

        // 0.001000000 => should display as "0.001"
        $time = new HighResolutionTime(0, 1000000); // 1,000,000ns = 0.001s
        static::assertSame('0.001s', $time->toString());

        // 3.000000000 => should display as "3"
        $time = new HighResolutionTime(3, 0);
        static::assertSame('3s', $time->toString());
    }

    public function test_to_string_keeps_every_nanosecond_of_a_large_second_count(): void
    {
        static::assertSame('1073741824.123456789s', new HighResolutionTime(1_073_741_824, 123_456_789)->toString());
    }

    #[TestWith([10, 'Precision must be between 0 and 9, got 10.'])]
    #[TestWith([-1, 'Precision must be between 0 and 9, got -1.'])]
    public function test_to_string_refuses_a_precision_outside_zero_to_nine(int $precision, string $message): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessageIsOrContains($message);

        new HighResolutionTime(1, 5)->toString($precision);
    }

    #[TestWith([1, 123_456_789, 3, '1.123s'])]
    #[TestWith([1, 123_500_000, 3, '1.124s'])]
    #[TestWith([1, 999_999_999, 3, '2s'])]
    #[TestWith([10, 400_000_000, 0, '10s'])]
    #[TestWith([10, 500_000_000, 0, '11s'])]
    #[TestWith([1, 5, 9, '1.000000005s'])]
    #[TestWith([-1, 999_999_999, 3, '0s'])]
    public function test_to_string_rounds_half_up_to_the_precision(
        int $seconds,
        int $nanoseconds,
        int $precision,
        string $expected,
    ): void {
        static::assertSame($expected, new HighResolutionTime($seconds, $nanoseconds)->toString($precision));
    }

    public function test_to_string_of_a_negative_time_keeps_its_sign(): void
    {
        static::assertSame('-0.5s', new HighResolutionTime(-1, 500_000_000)->toString());
    }
}
