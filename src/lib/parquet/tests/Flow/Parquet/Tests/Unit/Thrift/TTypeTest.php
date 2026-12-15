<?php

declare(strict_types=1);

namespace Flow\Parquet\Tests\Unit\Thrift;

use PHPUnit\Framework\TestCase;
use ReflectionClass;
use Thrift\Type\TType;

final class TTypeTest extends TestCase
{
    public function test_wire_type_ids_match_the_thrift_specification(): void
    {
        static::assertSame(
            [
                'STOP' => 0,
                'BOOL' => 2,
                'BYTE' => 3,
                'DOUBLE' => 4,
                'I16' => 6,
                'I32' => 8,
                'I64' => 10,
                'STRING' => 11,
                'STRUCT' => 12,
                'MAP' => 13,
                'SET' => 14,
                'LST' => 15,
            ],
            new ReflectionClass(TType::class)->getConstants(),
        );
    }
}
