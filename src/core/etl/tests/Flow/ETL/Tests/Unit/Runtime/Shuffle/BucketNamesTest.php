<?php

declare(strict_types=1);

namespace Flow\ETL\Tests\Unit\Runtime\Shuffle;

use Flow\ETL\Runtime\Shuffle\BucketNames;
use PHPUnit\Framework\TestCase;

final class BucketNamesTest extends TestCase
{
    public function test_every_bucket_namespace_of_a_run_carries_its_id(): void
    {
        $names = new BucketNames('r1');

        static::assertSame('read-r1', $names->read());
        static::assertSame('shuffle-r1-0', $names->shuffle(0));
        static::assertSame('shuffle-r1-1', $names->shuffle(1));
        static::assertSame('range-r1', $names->range());
        static::assertSame('range-r1-bounds', $names->bounds());
        static::assertSame('broadcast-r1', $names->broadcast());
        static::assertSame('bucket-r1', $names->bucket());
    }
}
