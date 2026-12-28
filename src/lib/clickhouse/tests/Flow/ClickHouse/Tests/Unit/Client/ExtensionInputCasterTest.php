<?php

declare(strict_types=1);

namespace Flow\ClickHouse\Tests\Unit\Client;

use ArrayIterator;
use DateTimeImmutable;
use Flow\ClickHouse\Client\ExtensionInputCaster;
use Flow\ClickHouse\Exception\QueryException;
use InvalidArgumentException;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\Attributes\TestWith;
use PHPUnit\Framework\TestCase;
use stdClass;

final class ExtensionInputCasterTest extends TestCase
{
    /**
     * @return iterable<string, array{string, mixed, string}>
     */
    public static function refused_values(): iterable
    {
        yield 'bool for Int32' => ['Int32', true, 'a bool is no number of this column'];
        yield 'bool for UInt64' => ['UInt64', false, 'a bool is no number of this column'];
        yield 'bool for Nullable(Int8)' => ['Nullable(Int8)', true, 'a bool is no number of this column'];
        yield 'bool for Decimal' => ['Decimal(9, 2)', true, 'a bool is no number of this column'];
        yield 'bool for Float32' => ['Float32', true, 'a bool is no number of this column'];
        yield 'Time with a fraction' => [
            'Time',
            '10:00:00.5',
            'the time "10:00:00.5" has a fraction, and Time holds whole seconds',
        ];
        yield 'short Tuple' => ['Tuple(a UInt8, b String)', [1], 'a Tuple of 1 elements, and the type has 2'];
        yield 'long Tuple' => ['Tuple(UInt8)', [1, 2], 'a Tuple of 2 elements, and the type has 1'];
    }

    /**
     * @return iterable<string, array{string, mixed, mixed}>
     */
    public static function values(): iterable
    {
        yield 'Nullable without a conversion' => ['Nullable(String)', null, null];
        yield 'Array without a conversion' => ['Array(String)', ['a'], ['a']];
        yield 'LowCardinality' => ['LowCardinality(String)', 'a', 'a'];
        yield 'Array of whole numbers' => ['Array(Int64)', [1, PHP_INT_MAX], [1, PHP_INT_MAX]];
        yield 'Int32' => ['Int32', 5, 5];
        yield 'Int64 smallest' => ['Int64', PHP_INT_MIN, PHP_INT_MIN];
        yield 'UInt64 largest as text' => ['UInt64', '18446744073709551615', '18446744073709551615'];
        yield 'Nullable(Int32) null' => ['Nullable(Int32)', null, null];
        yield 'Decimal text' => ['Decimal(9, 2)', '1.50', '1.50'];
        yield 'Decimal int' => ['Decimal(9, 2)', 5, 5];
        yield 'Decimal float' => ['Decimal(9, 2)', 1.5, '1.5'];
        yield 'Decimal small float' => ['Decimal(38, 10)', 1.5E-7, '0.00000015'];
        yield 'Decimal large float' => ['Decimal(38, 2)', 1.5E+20, '150000000000000000000'];
        yield 'Decimal negative exponent text' => ['Decimal(38, 10)', '-12.5e-3', '-0.0125'];
        yield 'Decimal exponent text' => ['Decimal(38, 2)', '1.25e1', '12.5'];
        yield 'Decimal zero with an exponent' => ['Decimal(38, 2)', '0.0e5', '0'];
        yield 'Decimal exponent out of range' => ['Decimal(38, 2)', '1e500', '1e500'];
        yield 'Decimal text that is no number' => ['Decimal(38, 2)', 'e', 'e'];
        yield 'Date of an object' => ['Date', new DateTimeImmutable('2026-07-15 23:00:00 UTC'), '2026-07-15'];
        yield 'Date text' => ['Date', '2026-07-15', '2026-07-15'];
        yield 'Date32 smallest' => ['Date32', '1900-01-01', '1900-01-01'];
        yield 'Date32 largest' => ['Date32', new DateTimeImmutable('2299-12-31 UTC'), '2299-12-31'];
        yield 'Date32 of no date text' => ['Date32', 'tomorrow', 'tomorrow'];
        yield 'Time' => ['Time', '01:02:03', 3_723];
        yield 'Time negative' => ['Time', '-00:00:01', -1];
        yield 'Time of an int' => ['Time', 5, 5];
        yield 'Time64' => ['Time64(3)', '00:00:01.5', 1.5];
        yield 'Time64 negative' => ['Time64(3)', '-00:01:00', -60.0];
        yield 'Float32' => ['Float32', 1.5, 1.5];
        yield 'Float64 bool' => ['Float64', true, true];
        yield 'DateTime text in the form of the server' => ['DateTime', '2026-07-15 10:34:56', '2026-07-15 10:34:56'];
        yield 'DateTime of an object' => [
            'DateTime',
            new DateTimeImmutable('2026-07-15 12:34:56.789 +02:00'),
            '2026-07-15 10:34:56',
        ];
        yield 'DateTime ISO text' => ['DateTime', '2026-07-15T10:34:56Z', '2026-07-15 10:34:56'];
        yield 'DateTime of no date' => ['DateTime', 'no date', 'no date'];
        yield 'DateTime of an int' => ['DateTime', 5, 5];
        yield 'DateTime64(3)' => [
            "DateTime64(3, 'UTC')",
            new DateTimeImmutable('2026-07-15 10:34:56.789123 UTC'),
            '2026-07-15 10:34:56.789',
        ];
        yield 'DateTime64(9)' => ['DateTime64(9)', '2026-07-15T10:34:56.789123Z', '2026-07-15 10:34:56.789123'];
        yield 'DateTime64(0)' => ['DateTime64(0)', '2026-07-15T10:34:56.789Z', '2026-07-15 10:34:56'];
        yield 'Nullable(Date) null' => ['Nullable(Date)', null, null];
        yield 'Nullable(Date)' => ['Nullable(Date)', new DateTimeImmutable('2026-07-15 UTC'), '2026-07-15'];
        yield 'Array of Date' => ['Array(Date)', [new DateTimeImmutable('2026-07-15 UTC')], ['2026-07-15']];
        yield 'empty Array' => ['Array(Date)', [], []];
        yield 'Array of no array' => ['Array(Date)', 'a', 'a'];
        yield 'Map with text keys' => ['Map(String, UInt8)', ['a' => 1], ['a' => 1]];
        yield 'Map with a key that PHP made an int' => [
            'Map(String, UInt8)',
            ['1' => 1, 'a' => 2],
            [['1', 1], ['a', 2]],
        ];
        yield 'Map of an object' => ['Map(String, UInt8)', (object) ['a' => 1], [['a', 1]]];
        yield 'Map with int keys' => ['Map(Int32, UInt8)', [1 => 1], [1 => 1]];
        yield 'empty Map' => ['Map(String, UInt8)', [], []];
        yield 'Map of no array' => ['Map(String, UInt8)', null, null];
        yield 'Tuple by names' => [
            'Tuple(a UInt8, at Date)',
            ['at' => new DateTimeImmutable('2026-07-15 UTC'), 'a' => 1],
            [1, '2026-07-15'],
        ];
        yield 'Tuple by positions' => ['Tuple(UInt8, String)', [1, 'a'], [1, 'a']];
        yield 'Tuple of an object' => ['Tuple(a UInt8)', (object) ['a' => 1], [1]];
        yield 'Tuple of no array' => ['Tuple(a UInt8)', 'a', 'a'];
        yield 'Nullable(Tuple) value' => ['Nullable(Tuple(a Date))', ['a' => '2026-07-15'], ['2026-07-15']];
    }

    #[TestWith([
        'Date32',
        '1899-12-31',
        'Column "v" has the date 1899-12-31, and the clickhouse extension writes a Date32 only from 1900-01-01 to 2299-12-31. Use clickhouse_curl_transport().',
    ])]
    #[TestWith([
        'Date32',
        '2300-01-01',
        'Column "v" has the date 2300-01-01, and the clickhouse extension writes a Date32 only from 1900-01-01 to 2299-12-31. Use clickhouse_curl_transport().',
    ])]
    #[TestWith([
        'Nullable(Tuple(a UInt8))',
        null,
        'Column "v" has a NULL for the type Nullable(Tuple(a UInt8)), which the clickhouse extension cannot write. Use clickhouse_curl_transport().',
    ])]
    #[TestWith([
        'Float64',
        NAN,
        'Column "v" has NaN or an infinite value, which the clickhouse extension cannot write. Use clickhouse_curl_transport() and pass the text \'nan\', \'inf\' or \'-inf\'.',
    ])]
    #[TestWith([
        'Float32',
        '-inf',
        'Column "v" has NaN or an infinite value, which the clickhouse extension cannot write. Use clickhouse_curl_transport() and pass the text \'nan\', \'inf\' or \'-inf\'.',
    ])]
    public function test_a_value_that_the_extension_cannot_write(string $type, mixed $value, string $message): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessageIs($message);

        new ExtensionInputCaster([
            ['name' => 'id', 'type' => 'String'],
            ['name' => 'v', 'type' => $type],
        ])->castBlock([['a', 1], ['b', $value]]);
    }

    #[TestWith(['Int256', 'does not support'])]
    #[TestWith(['BFloat16', 'does not support'])]
    #[TestWith(['MultiLineString', 'does not support'])]
    #[TestWith(['Nothing', 'does not support'])]
    #[TestWith(['Nullable(Nothing)', 'does not support'])]
    #[TestWith(['NoSuchType', 'does not support'])]
    #[TestWith(['Map(String, Bool)', 'does not support'])]
    #[TestWith(['Array(Array(UInt8))', 'cannot write'])]
    public function test_a_type_that_cannot_be_written(string $type, string $reason): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessageIs(
            "Column \"v\" has ClickHouse type \"{$type}\", which the clickhouse extension {$reason}. Use clickhouse_curl_transport().",
        );

        new ExtensionInputCaster([['name' => 'v', 'type' => $type]]);
    }

    public function test_rows_without_a_conversion_come_back_as_a_list(): void
    {
        $value = new stdClass();
        $caster = new ExtensionInputCaster([['name' => 'v', 'type' => 'String'], ['name' => 'n', 'type' => 'UInt8']]);

        static::assertSame([[$value, true]], $caster->castBlock(['first' => [$value, true]]));
        static::assertSame([[$value, 1]], $caster->castBlock(new ArrayIterator(['first' => [$value, 1]])));
        static::assertSame([], $caster->castBlock([]));
    }

    public function test_columns_are_cast_by_their_position_in_a_row(): void
    {
        static::assertSame(
            [
                [5,    'a', '2026-07-15', '1.5'],
                [null, 'b', '2026-07-16', '2'],
            ],
            new ExtensionInputCaster([
                0 => ['name' => 'id', 'type' => 'Nullable(Int64)'],
                2 => ['name' => 'day', 'type' => 'Date'],
                3 => ['name' => 'amount', 'type' => 'Decimal(9, 2)'],
            ])->castBlock(new ArrayIterator([
                [5, 'a', new DateTimeImmutable('2026-07-15 UTC'), 1.5],
                [null, 'b', '2026-07-16', '2'],
            ])),
        );
    }

    #[TestWith(['Map(String, String)', [0 => 'a'], ['b' => 'y'], [['0', 'a']], [['b', 'y']]])]
    #[TestWith(['Map(String, String)', ['a' => 'x'], ['b' => 'y'], ['a' => 'x'], ['b' => 'y']])]
    #[TestWith(['Map(String, String)', ['a' => 'x'], null, [['a', 'x']], null])]
    #[TestWith(['Map(UUID, String)', ['b' => 'y'], [0 => 'a'], [['b', 'y']], [['0', 'a']]])]
    #[TestWith(['Map(Int32, String)', [0 => 'a'], [1 => 'y'], [0 => 'a'], [1 => 'y']])]
    #[TestWith(['Array(Map(String, String))', [[0 => 'a']], [['b' => 'y']], [[['0', 'a']]], [[['b', 'y']]]])]
    #[TestWith(['Array(Map(String, String))', [['a' => 'x']], [['b' => 'y']], [[['a', 'x']]], [[['b', 'y']]]])]
    #[TestWith([
        'Tuple(a Map(String, String))',
        ['a' => [0 => 'a']],
        ['a' => ['b' => 'y']],
        [[['0', 'a']]],
        [[['b', 'y']]],
    ])]
    public function test_a_block_decides_the_form_of_a_text_key_map_column(
        string $type,
        mixed $first,
        mixed $second,
        mixed $firstCast,
        mixed $secondCast,
    ): void {
        $caster = new ExtensionInputCaster([1 => ['name' => 'v', 'type' => $type]]);

        static::assertSame([[1, $firstCast], [2, $secondCast]], $caster->castBlock([[1, $first], [2, $second]]));
        static::assertSame(
            [[1, $firstCast], [2, $secondCast]],
            $caster->castBlock(new ArrayIterator([[1, $first], [2, $second]])),
        );
    }

    #[TestWith(['Geometry'])]
    #[TestWith(['Array(Geometry)'])]
    public function test_geometry_cannot_be_written(string $type): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessageIsOrContains('Column "v" has the type Geometry, and insert() cannot write it');

        new ExtensionInputCaster([['name' => 'v', 'type' => $type]]);
    }

    #[DataProvider('refused_values')]
    public function test_refused_value(string $type, mixed $value, string $reason): void
    {
        try {
            new ExtensionInputCaster([['name' => 'v', 'type' => $type]])->castBlock([[$value]]);
            static::fail('The value was accepted.');
        } catch (QueryException $exception) {
            static::assertStringContainsString('"v"', $exception->getMessage());
            static::assertStringContainsString($reason, $exception->getMessage());
        }
    }

    #[DataProvider('values')]
    public function test_value(string $type, mixed $value, mixed $expected): void
    {
        static::assertSame(
            [['a', $expected], ['b', $expected]],
            new ExtensionInputCaster([1 => ['name' => 'v', 'type' => $type]])->castBlock([
                ['a', $value],
                ['b', $value],
            ]),
        );
    }
}
