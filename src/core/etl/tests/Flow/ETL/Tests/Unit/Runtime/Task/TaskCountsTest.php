<?php

declare(strict_types=1);

namespace Flow\ETL\Tests\Unit\Runtime\Task;

use Flow\ETL\Foundation\Describe\Json;
use Flow\ETL\Runtime\Task\TaskCounts;
use Flow\Types\Exception\InvalidTypeException;
use PHPUnit\Framework\TestCase;

final class TaskCountsTest extends TestCase
{
    public function test_normalize_round_trips(): void
    {
        $outcome = new TaskCounts(10, false, 4, true);

        static::assertEquals($outcome, TaskCounts::fromArray(Json::decode(Json::encode($outcome->normalize()))));
        static::assertSame(
            [
                'source_rows' => 10,
                'complete' => false,
                'output_rows' => 4,
                'limit_reached' => true,
            ],
            $outcome->normalize(),
        );
    }

    public function test_from_array_raises_negative_counts_to_zero(): void
    {
        static::assertEquals(
            new TaskCounts(0, true, 0, false),
            TaskCounts::fromArray([
                'source_rows' => -5,
                'complete' => true,
                'output_rows' => 0,
                'limit_reached' => false,
            ]),
        );
        static::assertEquals(
            new TaskCounts(0, true, 0, false),
            TaskCounts::fromArray([
                'source_rows' => 0,
                'complete' => true,
                'output_rows' => -5,
                'limit_reached' => false,
            ]),
        );
    }

    public function test_from_array_refuses_a_wrong_type(): void
    {
        $this->expectException(InvalidTypeException::class);

        TaskCounts::fromArray([
            'source_rows' => '10',
            'complete' => true,
            'output_rows' => 1,
            'limit_reached' => false,
        ]);
    }
}
