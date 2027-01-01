<?php

declare(strict_types=1);

namespace Flow\ETL\Tests\Unit\Runtime\Task;

use Flow\ETL\Foundation\Describe\Json;
use Flow\ETL\Runtime\Task\PartitionedRows;
use Flow\Types\Exception\InvalidTypeException;
use PHPUnit\Framework\TestCase;

final class PartitionedRowsTest extends TestCase
{
    public function test_normalize_round_trips_with_int_bucket_keys(): void
    {
        $written = new PartitionedRows([0 => 3, 2 => 1]);

        static::assertEquals($written, PartitionedRows::fromArray(Json::decode(Json::encode($written->normalize()))));
        static::assertSame([0 => 3, 2 => 1], Json::decode(Json::encode($written->normalize()))['rows'] ?? null);
    }

    public function test_from_array_refuses_a_wrong_type(): void
    {
        $this->expectException(InvalidTypeException::class);

        PartitionedRows::fromArray(['rows' => ['0' => '3']]);
    }
}
