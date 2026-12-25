<?php

declare(strict_types=1);

namespace Flow\ClickHouse\Tests\Unit\Sql;

use DateTimeImmutable;
use Flow\ClickHouse\Sql\InputColumn;
use InvalidArgumentException;
use PHPUnit\Framework\Attributes\TestWith;
use PHPUnit\Framework\TestCase;
use RuntimeException;

use function sprintf;
use function str_replace;

final class InputColumnTest extends TestCase
{
    private const string DECIMAL = <<<'SQL'
        accurateCast(multiIf(match(#, '^[-+]?0+(\\.0*)?[eE][-+]?[0-9]+$'), '0', match(#, '^[-+]?0*[0-9]{1,16}(\\.[0-9]{0,2}0*)?$') OR match(#, '^[-+]?[0-9]+(\\.[0-9]*)?[eE][-+]?[0-9]{1,4}$') AND length(extract(#, '\\.([0-9]*)')) - length(extract(replaceOne(#, '.', ''), '(0*)[eE]')) - toInt32OrZero(extract(#, '[eE]\\+?(-?[0-9]+)$')) <= 2 AND length(extract(replaceOne(#, '.', ''), '^[-+]?0*([0-9]*)')) - length(extract(#, '\\.([0-9]*)')) + toInt32OrZero(extract(#, '[eE]\\+?(-?[0-9]+)$')) <= 16, #, concat('not a value of Decimal(18, 2): ', #)), 'Decimal(18, 2)')
        SQL;

    #[TestWith(['String', 'Nullable(String)'])]
    #[TestWith(['FixedString(3)', 'Nullable(FixedString(3))'])]
    #[TestWith(['UUID', 'Nullable(UUID)'])]
    #[TestWith(['IPv4', 'Nullable(IPv4)'])]
    #[TestWith(['Bool', 'Nullable(Bool)'])]
    #[TestWith(['Float64', 'Nullable(Float64)'])]
    #[TestWith(['Date32', 'Nullable(Date32)'])]
    #[TestWith(['Time64(6)', 'Nullable(Time64(6))'])]
    #[TestWith(['JSON(a UInt8)', 'Nullable(JSON(a UInt8))'])]
    #[TestWith(["DateTime64(6, 'Europe/Warsaw')", "Nullable(DateTime64(6, 'Europe/Warsaw'))"])]
    #[TestWith(["Enum8('a' = 1, 'b, c)' = 2)", "Nullable(Enum8('a' = 1, 'b, c)' = 2))"])]
    #[TestWith(['Nullable(String)', 'Nullable(String)'])]
    #[TestWith(['LowCardinality(String)', 'LowCardinality(Nullable(String))'])]
    #[TestWith(['LowCardinality(Nullable(String))', 'LowCardinality(Nullable(String))'])]
    #[TestWith(['Array(String)', 'Array(Nullable(String))'])]
    #[TestWith(['Array(Array(Date))', 'Array(Array(Nullable(Date)))'])]
    #[TestWith(['Map(LowCardinality(String), Array(Date))', 'Map(LowCardinality(String), Array(Nullable(Date)))'])]
    #[TestWith([
        "Tuple(\n    `a, b` String,\n    c Nullable(Date))",
        'Tuple(`a, b` Nullable(String), c Nullable(Date))',
    ])]
    #[TestWith(['Tuple(String, Date)', 'Tuple(Nullable(String), Nullable(Date))'])]
    #[TestWith(['Nullable(Tuple(a String))', 'Nullable(Tuple(a Nullable(String)))'])]
    #[TestWith(['Point', 'Tuple(Nullable(Float64), Nullable(Float64))'])]
    #[TestWith(['Ring', 'Array(Tuple(Nullable(Float64), Nullable(Float64)))'])]
    #[TestWith(['LineString', 'Array(Tuple(Nullable(Float64), Nullable(Float64)))'])]
    #[TestWith(['Polygon', 'Array(Array(Tuple(Nullable(Float64), Nullable(Float64))))'])]
    #[TestWith(['MultiLineString', 'Array(Array(Tuple(Nullable(Float64), Nullable(Float64))))'])]
    #[TestWith(['MultiPolygon', 'Array(Array(Array(Tuple(Nullable(Float64), Nullable(Float64)))))'])]
    #[TestWith(['Nested(a String, b Date)', 'Array(Tuple(a Nullable(String), b Nullable(Date)))'])]
    #[TestWith(['SimpleAggregateFunction(anyLast, String)', 'Nullable(String)'])]
    #[TestWith(['Variant(String, UInt64)', 'Variant(String, UInt64)'])]
    #[TestWith(['Dynamic', 'Dynamic'])]
    #[TestWith(['AggregateFunction(sum, UInt64)', 'AggregateFunction(sum, UInt64)'])]
    public function test_a_type_without_a_number_cast_is_selected_by_its_name(string $type, string $declared): void
    {
        $column = new InputColumn('c', '`c`', $type);

        static::assertSame('`c` ' . $declared, $column->declaration);
        static::assertSame('`c`', $column->expression);
    }

    #[TestWith(['String', false])]
    #[TestWith(['Nullable(String)', true])]
    #[TestWith(['LowCardinality(String)', false])]
    #[TestWith(['LowCardinality(Nullable(String))', true])]
    #[TestWith(['SimpleAggregateFunction(sum, Int64)', false])]
    #[TestWith(['SimpleAggregateFunction(any, Nullable(String))', true])]
    #[TestWith(['SimpleAggregateFunction(any,Nullable(String))', true])]
    #[TestWith(['SimpleAggregateFunction(groupArrayArray(3), Array(Nullable(Int32)))', false])]
    #[TestWith(['SimpleAggregateFunction(any, LowCardinality(Nullable(String)))', true])]
    #[TestWith(['Array(Nullable(String))', false])]
    #[TestWith(['Variant(String, UInt8)', false])]
    #[TestWith(['Dynamic', false])]
    #[TestWith(['DOUBLE PRECISION', false])]
    public function test_is_nullable(string $type, bool $isNullable): void
    {
        static::assertSame($isNullable, InputColumn::isNullable($type));
    }

    #[TestWith(['String', 'Nullable(String)'])]
    #[TestWith(['JSON', 'Nullable(JSON)'])]
    #[TestWith(['Decimal(18, 2)', 'Nullable(Decimal(18, 2))'])]
    #[TestWith(['DOUBLE PRECISION', 'Nullable(DOUBLE PRECISION)'])]
    #[TestWith(['Nullable(String)', 'Nullable(String)'])]
    #[TestWith(['LowCardinality(String)', 'LowCardinality(Nullable(String))'])]
    #[TestWith(['LowCardinality(Nullable(String))', 'LowCardinality(Nullable(String))'])]
    #[TestWith(['SimpleAggregateFunction(sum, Int64)', 'SimpleAggregateFunction(sum, Nullable(Int64))'])]
    #[TestWith(['SimpleAggregateFunction(sum,Int64)', 'SimpleAggregateFunction(sum, Nullable(Int64))'])]
    #[TestWith([
        'SimpleAggregateFunction(any, LowCardinality(String))',
        'SimpleAggregateFunction(any, LowCardinality(Nullable(String)))',
    ])]
    #[TestWith(['SimpleAggregateFunction(any, Nullable(String))', 'SimpleAggregateFunction(any, Nullable(String))'])]
    #[TestWith(['SimpleAggregateFunction(any,Nullable(String))', 'SimpleAggregateFunction(any,Nullable(String))'])]
    #[TestWith(['SimpleAggregateFunction(any, Dynamic)', 'SimpleAggregateFunction(any, Dynamic)'])]
    #[TestWith(['Variant(String, UInt8)', 'Variant(String, UInt8)'])]
    #[TestWith(['Dynamic', 'Dynamic'])]
    #[TestWith(['Geometry', 'Geometry'])]
    public function test_nullable_form(string $type, string $nullable): void
    {
        static::assertSame($nullable, InputColumn::nullableForm($type));
    }

    #[TestWith(['AggregateFunction(sum, UInt64)', 'AggregateFunction(sum, UInt64)'])]
    #[TestWith(['Array(String)', 'Array(String)'])]
    #[TestWith(['LineString', 'LineString'])]
    #[TestWith(['Map(String, String)', 'Map(String, String)'])]
    #[TestWith(['MultiLineString', 'MultiLineString'])]
    #[TestWith(['MultiPolygon', 'MultiPolygon'])]
    #[TestWith(['Nested(a String)', 'Nested(a String)'])]
    #[TestWith(['Point', 'Point'])]
    #[TestWith(['Polygon', 'Polygon'])]
    #[TestWith(['Ring', 'Ring'])]
    #[TestWith(['Tuple(a String)', 'Tuple(a String)'])]
    #[TestWith(['SimpleAggregateFunction(groupArrayArray(3), Array(Int32))', 'Array(Int32)'])]
    public function test_a_type_without_a_nullable_form(string $type, string $refused): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessageIs(
            'ClickHouse has no nullable form of the type "'
            . $refused
            . '". Make the column not nullable, or use another ClickHouse type.',
        );

        InputColumn::nullableForm($type);
    }

    #[TestWith(['Int8'])]
    #[TestWith(['UInt16'])]
    #[TestWith(['Int32'])]
    #[TestWith(['UInt64'])]
    public function test_integer(string $type): void
    {
        $column = new InputColumn('c', '`c`', $type);

        static::assertSame('`c` Nullable(String)', $column->declaration);
        static::assertSame(sprintf("accurateCast(`c`, '%s')", $type), $column->expression);
    }

    #[TestWith(['UInt128'])]
    #[TestWith(['Int256'])]
    public function test_wide_integer(string $type): void
    {
        $column = new InputColumn('c', '`c`', $type);

        static::assertSame('`c` Nullable(String)', $column->declaration);
        static::assertSame(
            sprintf(
                "accurateCast(if(toString(to%1\$sOrZero(`c`)) = `c`, `c`, concat('not a value of %1\$s: ', `c`)), '%1\$s')",
                $type,
            ),
            $column->expression,
        );
    }

    #[TestWith(['Float32'])]
    #[TestWith(['BFloat16'])]
    public function test_small_float(string $type): void
    {
        $column = new InputColumn('c', '`c`', $type);

        static::assertSame('`c` Nullable(String)', $column->declaration);
        static::assertSame(
            sprintf(
                "accurateCast(if(isInfinite(to%1\$sOrZero(`c`)) AND NOT match(`c`, '(?i)inf'), concat('not a value of %1\$s: ', `c`), `c`), '%1\$s')",
                $type,
            ),
            $column->expression,
        );
    }

    public function test_uint8_accepts_a_bool(): void
    {
        static::assertSame(
            "accurateCast(transform(`c`, ['true', 'false'], ['1', '0'], `c`), 'UInt8')",
            new InputColumn('c', '`c`', 'UInt8')->expression,
        );
    }

    public function test_decimal(): void
    {
        $column = new InputColumn('c', '`c`', 'Decimal(18, 2)');

        static::assertSame('`c` Nullable(String)', $column->declaration);
        static::assertSame(str_replace('#', '`c`', self::DECIMAL), $column->expression);
    }

    public function test_decimal_without_integer_digits(): void
    {
        static::assertStringContainsString(
            "'^[-+]?0*[0-9]{0,1}(\\\\.[0-9]{0,4}0*)?$'",
            new InputColumn('c', '`c`', 'Decimal(4, 4)')->expression,
        );
    }

    public function test_nullable_decimal(): void
    {
        $column = new InputColumn('c', '`c`', 'Nullable(Decimal(18, 2))');

        static::assertSame('`c` Nullable(String)', $column->declaration);
        static::assertSame(
            'if(isNull(`c`), NULL, ' . str_replace('#', "ifNull(`c`, '0')", self::DECIMAL) . ')',
            $column->expression,
        );
    }

    #[TestWith([
        'Nullable(Int32)',
        'Nullable(String)',
        "if(isNull(`c`), NULL, accurateCast(ifNull(`c`, '0'), 'Int32'))",
    ])]
    #[TestWith(['Array(Int32)', 'Array(Nullable(String))', "arrayMap(v0 -> accurateCast(v0, 'Int32'), `c`)"])]
    #[TestWith([
        'Array(Nullable(Int32))',
        'Array(Nullable(String))',
        "arrayMap(v0 -> if(isNull(v0), NULL, accurateCast(ifNull(v0, '0'), 'Int32')), `c`)",
    ])]
    #[TestWith([
        'Array(Array(Int32))',
        'Array(Array(Nullable(String)))',
        "arrayMap(v0 -> arrayMap(v1 -> accurateCast(v1, 'Int32'), v0), `c`)",
    ])]
    #[TestWith([
        'Map(String, UInt64)',
        'Map(String, Nullable(String))',
        "mapFromArrays(mapKeys(`c`), arrayMap(v0 -> accurateCast(v0, 'UInt64'), mapValues(`c`)))",
    ])]
    #[TestWith([
        'Map(LowCardinality(String), Array(UInt64))',
        'Map(LowCardinality(String), Array(Nullable(String)))',
        "mapFromArrays(mapKeys(`c`), arrayMap(v0 -> arrayMap(v1 -> accurateCast(v1, 'UInt64'), v0), mapValues(`c`)))",
    ])]
    #[TestWith(['LowCardinality(Int32)', 'Nullable(String)', "accurateCast(`c`, 'Int32')"])]
    #[TestWith([
        'LowCardinality(Nullable(Int32))',
        'Nullable(String)',
        "if(isNull(`c`), NULL, accurateCast(ifNull(`c`, '0'), 'Int32'))",
    ])]
    #[TestWith(['SimpleAggregateFunction(max, Int32)', 'Nullable(String)', "accurateCast(`c`, 'Int32')"])]
    #[TestWith([
        'SimpleAggregateFunction(groupArrayArray(3), Array(Int32))',
        'Array(Nullable(String))',
        "arrayMap(v0 -> accurateCast(v0, 'Int32'), `c`)",
    ])]
    #[TestWith([
        'Map(Int32, String)',
        'Map(String, Nullable(String))',
        "mapFromArrays(arrayMap(v0 -> accurateCast(v0, 'Int32'), mapKeys(`c`)), mapValues(`c`))",
    ])]
    #[TestWith([
        'Map(LowCardinality(Int32), Int16)',
        'Map(String, Nullable(String))',
        "mapFromArrays(arrayMap(v0 -> accurateCast(v0, 'Int32'), mapKeys(`c`)), arrayMap(v0 -> accurateCast(v0, 'Int16'), mapValues(`c`)))",
    ])]
    #[TestWith([
        'Nested(a Int32, b String)',
        'Array(Tuple(a Nullable(String), b Nullable(String)))',
        "arrayMap(v0 -> tuple(accurateCast(tupleElement(v0, 1), 'Int32'), tupleElement(v0, 2)), `c`)",
    ])]
    #[TestWith([
        'Tuple(a Int32, b String)',
        'Tuple(a Nullable(String), b Nullable(String))',
        "tuple(accurateCast(tupleElement(`c`, 1), 'Int32'), tupleElement(`c`, 2))",
    ])]
    #[TestWith([
        'Array(Tuple(a UInt64, b Nullable(Date)))',
        'Array(Tuple(a Nullable(String), b Nullable(Date)))',
        "arrayMap(v0 -> tuple(accurateCast(tupleElement(v0, 1), 'UInt64'), tupleElement(v0, 2)), `c`)",
    ])]
    #[TestWith([
        'Nullable(Tuple(a Int32))',
        'Nullable(Tuple(a Nullable(String)))',
        "if(isNull(`c`), NULL, tuple(accurateCast(tupleElement(`c`, 1), 'Int32')))",
    ])]
    public function test_a_number_inside_another_type(string $type, string $declared, string $expression): void
    {
        $column = new InputColumn('c', '`c`', $type);

        static::assertSame('`c` ' . $declared, $column->declaration);
        static::assertSame($expression, $column->expression);
    }

    public function test_misplaced_date_names_the_row_and_the_column(): void
    {
        $previous = new RuntimeException('the first error');
        $refusal = InputColumn::misplacedDate(
            'events',
            ['id', 'v'],
            ['id' => 'UInt8', 'v' => 'JSON'],
            [[1, 'text'], [2, (object) ['a' => [new DateTimeImmutable('2026-07-15 UTC')]]]],
            5,
            $previous,
        );

        static::assertSame(
            'Row 6 for ClickHouse table "events" has a date object in column "v" of type JSON, at a place where this type takes no date object. Format the date as a text before the insert, or use a date type at that place: Date, Date32, DateTime or DateTime64.',
            $refusal?->getMessage(),
        );
        static::assertSame($previous, $refusal->getPrevious());
    }

    public function test_misplaced_date_of_rows_without_a_date_object(): void
    {
        static::assertNull(InputColumn::misplacedDate(
            'events',
            ['v'],
            ['v' => 'Map(String, String)'],
            [[null], ['2026-07-15'], [['timezone_type' => '3']], [(object) ['timezone_type' => '3']]],
        ));
    }

    #[TestWith(['Geometry'])]
    #[TestWith(['Array(Geometry)'])]
    #[TestWith(['Map(String, Geometry)'])]
    #[TestWith(['Tuple(a String, b Geometry)'])]
    #[TestWith(['Nested(a Geometry)'])]
    public function test_geometry_is_refused(string $type): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessageIs(
            'Column "shape" has the type Geometry, and insert() cannot write it: ClickHouse stores a NULL inside a Geometry value as another value without an error. Use a column of the type Point, Ring, LineString, Polygon, MultiLineString or MultiPolygon.',
        );

        new InputColumn('shape', '`shape`', $type);
    }

    #[TestWith(["Enum8('Geometry' = 1)"])]
    #[TestWith(['Tuple(Geometry String)'])]
    public function test_the_word_geometry_is_not_the_type(string $type): void
    {
        static::assertSame('`c`', new InputColumn('c', '`c`', $type)->expression);
    }
}
