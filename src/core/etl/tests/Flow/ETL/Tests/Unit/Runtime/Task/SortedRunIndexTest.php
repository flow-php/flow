<?php

declare(strict_types=1);

namespace Flow\ETL\Tests\Unit\Runtime\Task;

use Flow\ETL\Foundation\Describe\Json;
use Flow\ETL\Kernels\Sort\RunIndex;
use Flow\ETL\Runtime\Task\SortedRunIndex;
use PHPUnit\Framework\TestCase;

final class SortedRunIndexTest extends TestCase
{
    public function test_normalize_round_trips(): void
    {
        $written = new SortedRunIndex(new RunIndex('range-r-0', [0], 10), 4);

        static::assertEquals($written, SortedRunIndex::fromArray(Json::decode(Json::encode($written->normalize()))));
    }
}
