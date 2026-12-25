<?php

declare(strict_types=1);

namespace Flow\ClickHouse\Tests\Unit\Client;

use Flow\ClickHouse\Client\QuerySummary;
use PHPUnit\Framework\TestCase;

final class QuerySummaryTest extends TestCase
{
    public function test_a_count_that_is_not_known_is_null(): void
    {
        $summary = new QuerySummary(null, null, null, 3, null);

        static::assertNull($summary->readRows);
        static::assertNull($summary->readBytes);
        static::assertSame(3, $summary->writtenRows);
        static::assertNull($summary->writtenBytes);
    }

    public function test_values(): void
    {
        $summary = new QuerySummary('query-id', 1, 2, 3, 4);

        static::assertSame('query-id', $summary->queryId);
        static::assertSame(1, $summary->readRows);
        static::assertSame(2, $summary->readBytes);
        static::assertSame(3, $summary->writtenRows);
        static::assertSame(4, $summary->writtenBytes);
    }
}
