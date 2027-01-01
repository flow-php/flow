<?php

declare(strict_types=1);

namespace Flow\ETL\Tests\Unit\Runtime\Launcher;

use Flow\ETL\Foundation\Exception\InvalidArgumentException;
use Flow\ETL\Runtime\Launcher\Capacity;
use PHPUnit\Framework\Attributes\TestWith;
use PHPUnit\Framework\TestCase;

use function max;

final class CapacityTest extends TestCase
{
    #[TestWith([1, 1])]
    #[TestWith([2, 2])]
    #[TestWith([3, 4])]
    #[TestWith([8, 8])]
    #[TestWith([9, 16])]
    public function test_partitions(int $workers, int $expected): void
    {
        static::assertSame($expected, new Capacity(4, 1 << 20, 1 << 20, 4)->partitions(max(1, $workers)));
    }

    #[TestWith([4, 100 << 20, 8 << 20, 1_000, 10, 0, 1])]
    #[TestWith([4, 100 << 20, 8 << 20, 1_000, 10, 100 << 20, 4])]
    #[TestWith([4, 100 << 20, 8 << 20, 1_000, 2, 100 << 20, 2])]
    #[TestWith([4, 100 << 20, 8 << 20, 3, 10, 100 << 20, 3])]
    #[TestWith([4, 100 << 20, 8 << 20, 1_000, 10, 9 << 20, 2])]
    #[TestWith([4, 100 << 20, 8 << 20, 1_000, 0, 100 << 20, 1])]
    public function test_workers_are_bounded_by_units_slots_max_and_bytes(
        int $slots,
        int $splitBytes,
        int $thresholdBytes,
        int $maxWorkers,
        int $units,
        int $bytes,
        int $expected,
    ): void {
        static::assertSame($expected, new Capacity(
            max(1, $slots),
            max(1, $splitBytes),
            max(1, $thresholdBytes),
            max(1, $maxWorkers),
        )->workers(max(0, $units), max(0, $bytes)));
    }

    public function test_slots_must_be_at_least_one(): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessageIsOrContains('Capacity slots must be at least 1');

        // @mago-expect analysis:invalid-argument
        new Capacity(slots: 0);
    }

    public function test_split_bytes_must_be_at_least_one(): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessageIsOrContains('Capacity splitBytes must be at least 1');

        // @mago-expect analysis:invalid-argument
        new Capacity(splitBytes: 0);
    }

    public function test_threshold_bytes_must_be_at_least_one(): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessageIsOrContains('Capacity thresholdBytes must be at least 1');

        // @mago-expect analysis:invalid-argument
        new Capacity(thresholdBytes: 0);
    }

    public function test_max_workers_must_be_at_least_one(): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessageIsOrContains('Capacity maxWorkers must be at least 1');

        // @mago-expect analysis:invalid-argument
        new Capacity(maxWorkers: 0);
    }

    public function test_the_defaults_are_one_slot_and_eight_mebibytes(): void
    {
        $capacity = new Capacity();

        static::assertSame([1, 128 << 20, 8 << 20], [
            $capacity->slots,
            $capacity->splitBytes,
            $capacity->thresholdBytes,
        ]);
    }

    #[TestWith([128 << 20, 0, 8, 128 << 20])]
    #[TestWith([128 << 20, 200 << 20, 8, 25 << 20])]
    #[TestWith([128 << 20, 10 << 20, 8, 4 << 20])]
    #[TestWith([128 << 20, 20 << 30, 8, 128 << 20])]
    #[TestWith([1 << 20, 20 << 30, 8, 1 << 20])]
    #[TestWith([128 << 20, (40 << 20) + 1, 8, (5 << 20) + 1])]
    #[TestWith([1, 20 << 20, 8, 1])]
    public function test_split_bytes_is_the_upper_bound_of_one_split_per_worker(
        int $splitBytes,
        int $totalBytes,
        int $concurrency,
        int $expected,
    ): void {
        static::assertSame($expected, new Capacity(splitBytes: max(1, $splitBytes))->splitBytes(
            max(0, $totalBytes),
            max(1, $concurrency),
        ));
    }
}
