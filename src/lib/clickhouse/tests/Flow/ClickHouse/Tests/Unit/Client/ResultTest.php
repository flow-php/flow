<?php

declare(strict_types=1);

namespace Flow\ClickHouse\Tests\Unit\Client;

use Flow\ClickHouse\Client\Result;
use PHPUnit\Framework\TestCase;

use function iterator_to_array;

final class ResultTest extends TestCase
{
    public function test_values(): void
    {
        $columns = [['name' => 'id', 'type' => 'UInt8']];
        $result = new Result($columns, (static fn() => yield ['id' => 1])());

        static::assertSame($columns, $result->columns);
        static::assertSame([['id' => 1]], iterator_to_array($result->rows));
        static::assertNull($result->queryId);
    }

    public function test_query_id(): void
    {
        static::assertSame('query-id', new Result([], (static fn() => yield from [])(), 'query-id')->queryId);
    }
}
