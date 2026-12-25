<?php

declare(strict_types=1);

namespace Flow\ClickHouse\Tests\Unit\Client;

use Flow\ClickHouse\Client\ExtensionResultCaster;
use InvalidArgumentException;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\Attributes\TestWith;
use PHPUnit\Framework\TestCase;

final class ExtensionResultCasterTest extends TestCase
{
    /**
     * @return iterable<string, array{string, mixed, mixed}>
     */
    public static function values(): iterable
    {
        yield 'UInt64 largest' => ['UInt64', '18446744073709551615', '18446744073709551615'];
        yield 'UInt64 of an int' => ['UInt64', 5, '5'];
        yield 'DateTime' => ['DateTime', '2026-07-15 10:34:56', '2026-07-15T10:34:56Z'];
        yield 'DateTime64' => ["DateTime64(3, 'UTC')", '2026-07-15 10:34:56.120', '2026-07-15T10:34:56.120Z'];
        yield 'Decimal' => ['Decimal(18, 4)', '12.5000', '12.5'];
        yield 'Decimal, whole' => ['Decimal(18, 4)', '12.0000', '12'];
        yield 'Decimal64 without a fraction' => ['Decimal(18, 0)', '120', '120'];
        yield 'Decimal128' => ['Decimal128(4)', '-0.5000', '-0.5'];
        yield 'Float32' => ['Float32', 0.10000000149011612, 0.1];
        yield 'Float32, 8 digits' => ['Float32', 16_777_217.0, 16_777_217.0];
        yield 'Float32, 9 digits' => ['Float32', 12_463.2294921875, 12_463.2295];
        yield 'Float32 zero' => ['Float32', 0.0, 0.0];
        yield 'Float32 infinite' => ['Float32', INF, INF];
        yield 'Float32 of no float' => ['Float32', 'nan', 'nan'];
        yield 'Nullable null' => ['Nullable(UInt64)', null, null];
        yield 'Nullable value' => ['Nullable(DateTime)', '2026-07-15 10:34:56', '2026-07-15T10:34:56Z'];
        yield 'LowCardinality' => ['LowCardinality(String)', 'a', 'a'];
        yield 'Array' => ['Array(UInt64)', [1, 2], ['1', '2']];
        yield 'empty Array' => ['Array(UInt64)', [], []];
        yield 'Array of no array' => ['Array(UInt64)', null, null];
        yield 'Array of Nullable' => ['Array(Nullable(Decimal(9, 2)))', ['1.50', null], ['1.5', null]];
        yield 'Map value' => ['Map(String, UInt64)', ['a' => 1], ['a' => '1']];
        yield 'empty Map' => ['Map(String, UInt64)', [], []];
        yield 'Map without a conversion' => ['Map(String, Int32)', ['a' => 1], ['a' => 1]];
        yield 'SimpleAggregateFunction' => ['SimpleAggregateFunction(max, UInt64)', 7, '7'];
        yield 'Tuple with names' => ['Tuple(id UInt64, name String)', [1, 'a'], ['id' => '1', 'name' => 'a']];
        yield 'Tuple without names' => ['Tuple(UInt64, String)', [1, 'a'], ['1', 'a']];
        yield 'Tuple without a conversion' => ['Tuple(UInt8, String)', [1, 'a'], [1, 'a']];
        yield 'Tuple of no array' => ['Tuple(id UInt64)', null, null];
        yield 'Tuple with a missing element' => ['Tuple(id UInt64, at DateTime)', [1], ['id' => '1', 'at' => null]];
        yield 'Tuple with names and another length' => ['Tuple(id UInt8, name String)', [1], [1]];
        yield 'nested DateTime of no text' => ['Array(DateTime)', [5], [5]];
        yield 'nested Decimal of no text' => ['Array(Decimal(9, 2))', [5, '1.50', '15'], [5, '1.5', '15']];
        yield 'Nullable without a conversion' => ['Nullable(String)', null, null];
        yield 'Array without a conversion' => ['Array(String)', ['a'], ['a']];
        yield 'String' => ['String', 'text', 'text'];
        yield 'Bool' => ['Bool', true, true];
        yield 'Int64 smallest' => ['Int64', PHP_INT_MIN, PHP_INT_MIN];
        yield 'Int128 as text' => [
            'Int128',
            '-170141183460469231731687303715884105728',
            '-170141183460469231731687303715884105728',
        ];
        yield 'Date' => ['Date', '2026-07-15', '2026-07-15'];
        yield 'UUID' => ['UUID', '61f0c404-5cb3-11e7-907b-a6006ad3dba0', '61f0c404-5cb3-11e7-907b-a6006ad3dba0'];
        yield 'Point' => ['Point', [1.0, 2.0], [1.0, 2.0]];
    }

    #[TestWith(['Int256'])]
    #[TestWith(['UInt256'])]
    #[TestWith(['Decimal(76, 2)'])]
    #[TestWith(['JSON'])]
    #[TestWith(['Dynamic'])]
    #[TestWith(['Variant(String, UInt8)'])]
    #[TestWith(['BFloat16'])]
    #[TestWith(['Geometry'])]
    #[TestWith(['LineString'])]
    #[TestWith(['MultiLineString'])]
    #[TestWith(['Nested(a UInt8)'])]
    #[TestWith(['LowCardinality(UInt8)'])]
    #[TestWith(['Map(Date, UInt64)'])]
    #[TestWith(['Map(String, Bool)'])]
    #[TestWith(['Array(BFloat16)'])]
    #[TestWith(['Nullable(Int256)'])]
    #[TestWith(['Tuple(UInt8, JSON)'])]
    #[TestWith(['SimpleAggregateFunction(max, Int256)'])]
    #[TestWith(['NoSuchType'])]
    public function test_a_type_that_is_not_carried_is_refused(string $type): void
    {
        static::assertFalse(ExtensionResultCaster::carries($type));

        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessageIs(
            "Column \"v\" has ClickHouse type \"{$type}\", which the clickhouse extension does not support. Cast the column in the query, or use clickhouse_curl_transport().",
        );

        new ExtensionResultCaster([['name' => 'v', 'type' => $type]]);
    }

    public function test_cast_block_keeps_the_rows_and_the_other_columns(): void
    {
        static::assertSame(
            [
                ['id' => '1', 'name' => 'a', 'at' => '2026-07-15T10:34:56Z', 'amount' => '1.5'],
                ['id' => '2', 'name' => 'b', 'at' => '2026-07-16T00:00:00Z', 'amount' => '0'],
            ],
            new ExtensionResultCaster([
                ['name' => 'id', 'type' => 'UInt64'],
                ['name' => 'name', 'type' => 'String'],
                ['name' => 'at', 'type' => 'DateTime'],
                ['name' => 'amount', 'type' => 'Decimal(9, 2)'],
            ])->castBlock([
                ['id' => 1, 'name' => 'a', 'at' => '2026-07-15 10:34:56', 'amount' => '1.50'],
                ['id' => 2, 'name' => 'b', 'at' => '2026-07-16 00:00:00', 'amount' => '0.00'],
            ]),
        );
    }

    public function test_cast_block_of_no_row(): void
    {
        static::assertSame([], new ExtensionResultCaster([['name' => 'id', 'type' => 'UInt64']])->castBlock([]));
    }

    public function test_every_carried_type_is_carried_alone_and_in_a_wrapper(): void
    {
        foreach (ExtensionResultCaster::CARRIED_TYPES as $type) {
            static::assertTrue(ExtensionResultCaster::carries($type), $type);
            static::assertTrue(ExtensionResultCaster::carries("Nullable({$type})"), $type);
            static::assertTrue(ExtensionResultCaster::carries("Array({$type})"), $type);
            static::assertTrue(ExtensionResultCaster::carries("Tuple(a {$type}, String)"), $type);
        }

        static::assertTrue(ExtensionResultCaster::carries('Decimal(38, 2)'));
        static::assertTrue(ExtensionResultCaster::carries('LowCardinality(Nullable(String))'));
        static::assertTrue(ExtensionResultCaster::carries('LowCardinality(FixedString(3))'));
        static::assertTrue(ExtensionResultCaster::carries('Map(UUID, Float64)'));
    }

    #[DataProvider('values')]
    public function test_value(string $type, mixed $value, mixed $expected): void
    {
        static::assertSame(
            [['v' => $expected]],
            new ExtensionResultCaster([['name' => 'v', 'type' => $type]])->castBlock([['v' => $value]]),
        );
    }
}
