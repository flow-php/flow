<?php

declare(strict_types=1);

namespace Flow\ETL\Tests\Unit\Kernels\Sort;

use Flow\ETL\Foundation\Describe\Json;
use Flow\ETL\Kernels\Sort\RunIndex;
use PHPUnit\Framework\TestCase;

final class RunIndexTest extends TestCase
{
    public function test_normalize_round_trips_and_names_its_buckets(): void
    {
        $index = new RunIndex('range-r-3', [0, 100_000], 150_000);

        static::assertEquals($index, RunIndex::fromArray(Json::decode(Json::encode($index->normalize()))));
        static::assertSame('range-r-3-index', $index->index());
        static::assertSame('range-r-3-sample', $index->sample());
        static::assertSame('range-r-3-index', RunIndex::indexOf('range-r-3'));
        static::assertSame('range-r-3-sample', RunIndex::sampleOf('range-r-3'));
    }
}
