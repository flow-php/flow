<?php

declare(strict_types=1);

namespace Flow\Parquet\Tests\Unit\Writer\PageBuilder;

use DateInterval;
use DateTimeImmutable;
use DateTimeZone;
use Flow\Parquet\ParquetFile\Schema\FlatColumn;
use Flow\Parquet\ParquetFile\Schema\LogicalType;
use Flow\Parquet\ParquetFile\Schema\PhysicalType;
use Flow\Parquet\Writer\PageBuilder\Dictionary;
use Generator;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\Attributes\TestWith;
use PHPUnit\Framework\TestCase;
use RuntimeException;

use function str_repeat;

use const INF;
use const NAN;

final class DictionaryTest extends TestCase
{
    public static function byte_array_date_time_logical_types_provider(): Generator
    {
        yield 'BYTE_ARRAY with DATE logical type' => [PhysicalType::BYTE_ARRAY, LogicalType::date()];
        yield 'BYTE_ARRAY with TIME logical type' => [PhysicalType::BYTE_ARRAY, LogicalType::time()];
        yield 'BYTE_ARRAY with TIMESTAMP logical type' => [PhysicalType::BYTE_ARRAY, LogicalType::timestamp()];
        yield 'FIXED_LEN_BYTE_ARRAY with DATE logical type' => [
            PhysicalType::FIXED_LEN_BYTE_ARRAY,
            LogicalType::date(),
        ];
        yield 'FIXED_LEN_BYTE_ARRAY with TIME logical type' => [
            PhysicalType::FIXED_LEN_BYTE_ARRAY,
            LogicalType::time(),
        ];
        yield 'FIXED_LEN_BYTE_ARRAY with TIMESTAMP logical type' => [
            PhysicalType::FIXED_LEN_BYTE_ARRAY,
            LogicalType::timestamp(),
        ];
    }

    public static function byte_array_string_logical_types_provider(): Generator
    {
        yield 'BYTE_ARRAY with STRING logical type' => [PhysicalType::BYTE_ARRAY, LogicalType::string()];
        yield 'BYTE_ARRAY with JSON logical type' => [PhysicalType::BYTE_ARRAY, LogicalType::json()];
        yield 'BYTE_ARRAY with BSON logical type' => [PhysicalType::BYTE_ARRAY, LogicalType::bson()];
        yield 'BYTE_ARRAY with UUID logical type' => [PhysicalType::BYTE_ARRAY, LogicalType::uuid()];
        yield 'BYTE_ARRAY with ENUM logical type' => [PhysicalType::BYTE_ARRAY, LogicalType::enum()];
        yield 'FIXED_LEN_BYTE_ARRAY with STRING logical type' => [
            PhysicalType::FIXED_LEN_BYTE_ARRAY,
            LogicalType::string(),
        ];
        yield 'FIXED_LEN_BYTE_ARRAY with JSON logical type' => [
            PhysicalType::FIXED_LEN_BYTE_ARRAY,
            LogicalType::json(),
        ];
        yield 'FIXED_LEN_BYTE_ARRAY with BSON logical type' => [
            PhysicalType::FIXED_LEN_BYTE_ARRAY,
            LogicalType::bson(),
        ];
        yield 'FIXED_LEN_BYTE_ARRAY with UUID logical type' => [
            PhysicalType::FIXED_LEN_BYTE_ARRAY,
            LogicalType::uuid(),
        ];
        yield 'FIXED_LEN_BYTE_ARRAY with ENUM logical type' => [
            PhysicalType::FIXED_LEN_BYTE_ARRAY,
            LogicalType::enum(),
        ];
    }

    public static function float_double_physical_types_provider(): Generator
    {
        yield 'FLOAT physical type' => [PhysicalType::FLOAT];
        yield 'DOUBLE physical type' => [PhysicalType::DOUBLE];
    }

    public static function int64_int32_physical_types_provider(): Generator
    {
        yield 'INT64 with DATE logical type' => [PhysicalType::INT64, LogicalType::date()];
        yield 'INT64 with TIME logical type' => [PhysicalType::INT64, LogicalType::time()];
        yield 'INT64 with TIMESTAMP logical type' => [PhysicalType::INT64, LogicalType::timestamp()];
        yield 'INT64 with null logical type' => [PhysicalType::INT64, null];
        yield 'INT32 with DATE logical type' => [PhysicalType::INT32, LogicalType::date()];
        yield 'INT32 with TIME logical type' => [PhysicalType::INT32, LogicalType::time()];
        yield 'INT32 with TIMESTAMP logical type' => [PhysicalType::INT32, LogicalType::timestamp()];
        yield 'INT32 with null logical type' => [PhysicalType::INT32, null];
    }

    public function test_all_null_values_returns_empty_dictionary(): void
    {
        $column = new FlatColumn('test_column', PhysicalType::INT32);
        $dictionary = new Dictionary($column);
        $indices = $dictionary->intern([null, null, null]);
        static::assertSame([], $dictionary->values());
        static::assertSame([], $indices);
    }

    #[DataProvider('byte_array_date_time_logical_types_provider')]
    public function test_byte_array_fixed_len_byte_array_with_date_time_logical_types(
        PhysicalType $physicalType,
        LogicalType $logicalType,
    ): void {
        $date1 = new DateTimeImmutable('2023-01-01');
        $date2 = new DateTimeImmutable('2023-01-02');
        $date3 = new DateTimeImmutable('2023-01-03');
        $date4 = new DateTimeImmutable('2023-01-04');

        $column = new FlatColumn('test_column', $physicalType, logicalType: $logicalType);
        $dictionary = new Dictionary($column);
        $indices = $dictionary->intern([
            $date1,
            $date2,
            $date3,
            $date2,
            $date1,
            $date4,
            null,
            $date3,
        ]);
        static::assertCount(4, $dictionary->values());
        static::assertSame([0, 1, 2, 1, 0, 3, 2], $indices);
        static::assertEquals($date1, $dictionary->values()[0]);
        static::assertEquals($date2, $dictionary->values()[1]);
        static::assertEquals($date3, $dictionary->values()[2]);
        static::assertEquals($date4, $dictionary->values()[3]);
    }

    #[DataProvider('byte_array_string_logical_types_provider')]
    public function test_byte_array_fixed_len_byte_array_with_string_logical_types(
        PhysicalType $physicalType,
        LogicalType $logicalType,
    ): void {
        $column = new FlatColumn('test_column', $physicalType, logicalType: $logicalType);
        $dictionary = new Dictionary($column);
        $indices = $dictionary->intern([
            'apple',
            'banana',
            'cherry',
            'banana',
            'apple',
            'date',
            null,
            'cherry',
        ]);
        static::assertSame(['apple', 'banana', 'cherry', 'date'], $dictionary->values());
        static::assertSame([0, 1, 2, 1, 0, 3, 2], $indices);
    }

    public function test_byte_array_with_decimal_logical_type(): void
    {
        $column = new FlatColumn('test_column', PhysicalType::BYTE_ARRAY, logicalType: LogicalType::decimal(2, 10));
        $dictionary = new Dictionary($column);
        $indices = $dictionary->intern(['1.23', '4.56', '7.89', '4.56', '1.23', '9.99', null, '7.89']);
        static::assertSame(['1.23', '4.56', '7.89', '9.99'], $dictionary->values());
        static::assertSame([0, 1, 2, 1, 0, 3, 2], $indices);
    }

    public function test_empty_data_returns_empty_dictionary(): void
    {
        $column = new FlatColumn('test_column', PhysicalType::INT32);
        $dictionary = new Dictionary($column);
        $indices = $dictionary->intern([]);
        static::assertSame([], $dictionary->values());
        static::assertSame([], $indices);
    }

    #[DataProvider('float_double_physical_types_provider')]
    public function test_float_double_physical_types(PhysicalType $physicalType): void
    {
        $column = new FlatColumn('test_column', $physicalType);
        $dictionary = new Dictionary($column);
        $indices = $dictionary->intern([1.5, 2.5, 3.5, 2.5, 1.5, 4.5, null, 3.5]);
        static::assertSame([1.5, 2.5, 3.5, 4.5], $dictionary->values());
        static::assertSame([0, 1, 2, 1, 0, 3, 2], $indices);
    }

    public function test_float_with_special_values(): void
    {
        $column = new FlatColumn('test_column', PhysicalType::FLOAT);
        $dictionary = new Dictionary($column);
        $indices = $dictionary->intern([1.0, INF, -INF, NAN, 1.0, INF, null]);
        static::assertCount(4, $dictionary->values());
        static::assertSame([0, 1, 2, 3, 0, 1], $indices);
        static::assertSame(1.0, $dictionary->values()[0]);
        static::assertSame(INF, $dictionary->values()[1]);
        static::assertSame(-INF, $dictionary->values()[2]);
        static::assertNan($dictionary->values()[3]);
    }

    #[DataProvider('int64_int32_physical_types_provider')]
    public function test_int64_int32_physical_types_with_date_time_timestamp_logical_types(
        PhysicalType $physicalType,
        ?LogicalType $logicalType,
    ): void {
        $column = new FlatColumn('test_column', $physicalType, logicalType: $logicalType);
        $dictionary = new Dictionary($column);
        $indices = $dictionary->intern([1, 2, 3, 2, 1, 4, null, 3]);
        static::assertSame([1, 2, 3, 4], $dictionary->values());
        static::assertSame([0, 1, 2, 1, 0, 3, 2], $indices);
    }

    #[DataProvider('int64_int32_physical_types_provider')]
    public function test_int64_int32_physical_types_with_default_logical_types(
        PhysicalType $physicalType,
        ?LogicalType $logicalType,
    ): void {
        $column = new FlatColumn('test_column', $physicalType, logicalType: $logicalType);
        $dictionary = new Dictionary($column);
        $indices = $dictionary->intern([10, 20, 30, 20, 10, 40, null, 30]);
        static::assertSame([10, 20, 30, 40], $dictionary->values());
        static::assertSame([0, 1, 2, 1, 0, 3, 2], $indices);
    }

    public function test_large_string_values(): void
    {
        $longString1 = str_repeat('a', 1000);
        $longString2 = str_repeat('b', 1000);
        $longString3 = str_repeat('c', 1000);

        $column = new FlatColumn('test_column', PhysicalType::BYTE_ARRAY, logicalType: LogicalType::string());
        $dictionary = new Dictionary($column);
        $indices = $dictionary->intern([
            $longString1,
            $longString2,
            $longString3,
            $longString2,
            $longString1,
        ]);
        static::assertSame([$longString1, $longString2, $longString3], $dictionary->values());
        static::assertSame([0, 1, 2, 1, 0], $indices);
    }

    public function test_maintains_order_of_first_occurrence(): void
    {
        $column = new FlatColumn('test_column', PhysicalType::INT32);
        $dictionary = new Dictionary($column);
        $indices = $dictionary->intern([3, 1, 2, 1, 3, 2]);
        static::assertSame([3, 1, 2], $dictionary->values());
        static::assertSame([0, 1, 2, 1, 0, 2], $indices);
    }

    public function test_single_unique_value_creates_single_entry_dictionary(): void
    {
        $column = new FlatColumn('test_column', PhysicalType::INT32);
        $dictionary = new Dictionary($column);
        $indices = $dictionary->intern([42, 42, 42, null, 42]);
        static::assertSame([42], $dictionary->values());
        static::assertSame([0, 0, 0, 0], $indices);
    }

    public function test_byte_array_without_a_listed_logical_type_builds_a_scalar_dictionary(): void
    {
        $dictionary = new Dictionary(new FlatColumn('test_column', PhysicalType::FIXED_LEN_BYTE_ARRAY, typeLength: 2));

        static::assertSame([0, 1, 0], $dictionary->intern(['ab', 'cd', 'ab']));
        static::assertSame(['ab', 'cd'], $dictionary->values());
    }

    #[TestWith([PhysicalType::INT96])]
    #[TestWith([PhysicalType::BOOLEAN])]
    public function test_a_type_without_a_dictionary_names_the_column_and_the_plain_encoding(PhysicalType $type): void
    {
        $this->expectException(RuntimeException::class);
        $this->expectExceptionMessageIsOrContains(
            'Column "test_column" of type '
            . $type->name
            . ' cannot be dictionary encoded, set its Option::COLUMNS_ENCODINGS entry to Encodings::PLAIN',
        );

        new Dictionary(new FlatColumn('test_column', $type))->intern([1, 2, 3]);
    }

    public function test_a_dictionary_is_extended_with_new_values_and_indexes_old_ones_where_they_are(): void
    {
        $dictionary = new Dictionary(FlatColumn::string('s'));

        static::assertSame([0, 1], $dictionary->intern(['a', 'b']));
        static::assertSame([2, 0, 3], $dictionary->intern(['c', 'a', 'd']));
        static::assertSame(['a', 'b', 'c', 'd'], $dictionary->values());
        static::assertSame(4, $dictionary->count());
    }

    public function test_float_and_object_dictionaries_are_extended_too(): void
    {
        $floats = new Dictionary(FlatColumn::double('d'));
        $floats->intern([1.5]);
        $dates = new Dictionary(FlatColumn::date('day'));
        $first = new DateTimeImmutable('2024-01-01');
        $dates->intern([$first]);

        static::assertSame([1, 0], $floats->intern([2.5, 1.5]));
        static::assertSame([1.5, 2.5], $floats->values());
        static::assertSame([1, 0], $dates->intern([new DateTimeImmutable('2024-01-02'), $first]));
        static::assertCount(2, $dates->values());
    }

    public static function scalar_value_types_provider(): Generator
    {
        yield 'integers' => [
            [10, 20, 30, 20, 10],
            [10, 20, 30],
            [0, 1, 2, 1, 0],
        ];

        yield 'integers with nulls' => [
            [10, null, 20, null, 10],
            [10, 20],
            [0, 1, 0],
        ];

        yield 'single integer repeated' => [
            [99, 99, 99, 99],
            [99],
            [0, 0, 0, 0],
        ];

        yield 'mixed positive and negative integers' => [
            [1, -1, 2, -2, 1],
            [1, -1, 2, -2],
            [0, 1, 2, 3, 0],
        ];
    }

    public function test_all_null_values_returns_empty_dictionary_scalar(): void
    {
        $column = FlatColumn::int32('test_column');
        $dictionary = new Dictionary($column);
        $indices = $dictionary->intern([null, null, null]);
        static::assertSame([], $dictionary->values());
        static::assertSame([], $indices);
    }

    public function test_alternating_pattern(): void
    {
        $column = FlatColumn::int32('test_column');
        $dictionary = new Dictionary($column);
        $indices = $dictionary->intern([1, 2, 1, 2, 1, 2, 1, 2]);
        static::assertSame([1, 2], $dictionary->values());
        static::assertSame([0, 1, 0, 1, 0, 1, 0, 1], $indices);
    }

    /**
     * @param array<null|scalar> $values
     * @param array<mixed> $expectedDictionary
     * @param array<int> $expectedIndices
     */
    #[DataProvider('scalar_value_types_provider')]
    public function test_different_scalar_types(array $values, array $expectedDictionary, array $expectedIndices): void
    {
        $column = FlatColumn::int32('test_column');
        $dictionary = new Dictionary($column);
        $indices = $dictionary->intern($values);
        static::assertSame($expectedDictionary, $dictionary->values());
        static::assertSame($expectedIndices, $indices);
    }

    public function test_duplicate_values_creates_indexed_dictionary(): void
    {
        $column = FlatColumn::int32('test_column');
        $dictionary = new Dictionary($column);
        $indices = $dictionary->intern([1, 2, 3, 2, 1, 4, 3]);
        static::assertSame([1, 2, 3, 4], $dictionary->values());
        static::assertSame([0, 1, 2, 1, 0, 3, 2], $indices);
    }

    public function test_edge_case_negative_values(): void
    {
        $column = FlatColumn::int32('test_column');
        $dictionary = new Dictionary($column);
        $indices = $dictionary->intern([-1, -2, -1, 0, -2]);
        static::assertSame([-1, -2, 0], $dictionary->values());
        static::assertSame([0, 1, 0, 2, 1], $indices);
    }

    public function test_edge_case_zero_values(): void
    {
        $column = FlatColumn::int32('test_column');
        $dictionary = new Dictionary($column);
        $indices = $dictionary->intern([0, 0, 0]);
        static::assertSame([0], $dictionary->values());
        static::assertSame([0, 0, 0], $indices);
    }

    public function test_empty_data_returns_empty_dictionary_scalar(): void
    {
        $column = FlatColumn::int32('test_column');
        $dictionary = new Dictionary($column);
        $indices = $dictionary->intern([]);
        static::assertSame([], $dictionary->values());
        static::assertSame([], $indices);
    }

    public function test_empty_strings(): void
    {
        $column = new FlatColumn('test_column', PhysicalType::BYTE_ARRAY);
        $dictionary = new Dictionary($column);
        $indices = $dictionary->intern(['', 'hello', '', 'world', '']);
        static::assertSame(['', 'hello', 'world'], $dictionary->values());
        static::assertSame([0, 1, 0, 2, 0], $indices);
    }

    public function test_float_values(): void
    {
        $column = new FlatColumn('test_column', PhysicalType::FLOAT);
        $dictionary = new Dictionary($column);
        $indices = $dictionary->intern([1.5, 2.5, 3.5, 2.5, 1.5]);
        static::assertSame([1.5, 2.5, 3.5], $dictionary->values());
        static::assertSame([0, 1, 2, 1, 0], $indices);
    }

    public function test_large_number_of_duplicates(): void
    {
        $column = FlatColumn::int32('test_column');
        $values = array_fill(0, 1000, 42);
        $dictionary = new Dictionary($column);
        $indices = $dictionary->intern($values);
        static::assertSame([42], $dictionary->values());
        static::assertSame(array_fill(0, 1000, 0), $indices);
    }

    public function test_large_number_of_unique_values(): void
    {
        $column = FlatColumn::int32('test_column');
        $values = range(1, 1000);
        $dictionary = new Dictionary($column);
        $indices = $dictionary->intern($values);
        static::assertSame($values, $dictionary->values());
        static::assertSame(array_keys($values), $indices);
    }

    public function test_maintains_first_occurrence_order(): void
    {
        $column = FlatColumn::int32('test_column');
        $dictionary = new Dictionary($column);
        $indices = $dictionary->intern([5, 2, 8, 1, 2, 5, 9]);
        static::assertSame([5, 2, 8, 1, 9], $dictionary->values());
        static::assertSame([0, 1, 2, 3, 1, 0, 4], $indices);
    }

    public function test_mixed_nulls_and_values(): void
    {
        $column = FlatColumn::int32('test_column');
        $dictionary = new Dictionary($column);
        $indices = $dictionary->intern([null, 1, null, 2, 1, null, 3, 2]);
        static::assertSame([1, 2, 3], $dictionary->values());
        static::assertSame([0, 1, 0, 2, 1], $indices);
    }

    public function test_multiple_unique_values_creates_ordered_dictionary(): void
    {
        $column = FlatColumn::int32('test_column');
        $dictionary = new Dictionary($column);
        $indices = $dictionary->intern([1, 2, 3, 4, 5]);
        static::assertSame([1, 2, 3, 4, 5], $dictionary->values());
        static::assertSame([0, 1, 2, 3, 4], $indices);
    }

    public function test_single_non_null_value_creates_single_entry_dictionary(): void
    {
        $column = FlatColumn::int32('test_column');
        $dictionary = new Dictionary($column);
        $indices = $dictionary->intern([42]);
        static::assertSame([42], $dictionary->values());
        static::assertSame([0], $indices);
    }

    public function test_single_value_with_nulls_creates_single_entry_dictionary(): void
    {
        $column = FlatColumn::int32('test_column');
        $dictionary = new Dictionary($column);
        $indices = $dictionary->intern([null, 42, null, 42, null]);
        static::assertSame([42], $dictionary->values());
        static::assertSame([0, 0], $indices);
    }

    public function test_special_characters_in_strings(): void
    {
        $column = new FlatColumn('test_column', PhysicalType::BYTE_ARRAY);
        $dictionary = new Dictionary($column);
        $indices = $dictionary->intern([
            'hello\nworld',
            'hello\tworld',
            'hello\nworld',
            'hello world',
        ]);
        static::assertSame(['hello\nworld', 'hello\tworld', 'hello world'], $dictionary->values());
        static::assertSame([0, 1, 0, 2], $indices);
    }

    public function test_string_values(): void
    {
        $column = new FlatColumn('test_column', PhysicalType::BYTE_ARRAY);
        $dictionary = new Dictionary($column);
        $indices = $dictionary->intern(['apple', 'banana', 'cherry', 'banana', 'apple']);
        static::assertSame(['apple', 'banana', 'cherry'], $dictionary->values());
        static::assertSame([0, 1, 2, 1, 0], $indices);
    }

    public function test_unicode_strings(): void
    {
        $column = new FlatColumn('test_column', PhysicalType::BYTE_ARRAY);
        $dictionary = new Dictionary($column);
        $indices = $dictionary->intern(['héllo', 'wörld', 'héllo', '测试']);
        static::assertSame(['héllo', 'wörld', '测试'], $dictionary->values());
        static::assertSame([0, 1, 0, 2], $indices);
    }

    public static function float_value_types_provider(): Generator
    {
        yield 'regular floats' => [
            [1.5, 2.5, 3.5, 2.5, 1.5],
            [1.5, 2.5, 3.5],
            [0,   1,   2,   1,   0],
        ];

        yield 'floats with nulls' => [
            [1.1, null, 2.2, null, 1.1],
            [1.1, 2.2],
            [0, 1, 0],
        ];

        yield 'single float repeated' => [
            [3.14, 3.14, 3.14, 3.14],
            [3.14],
            [0,    0,    0,    0],
        ];

        yield 'mixed precision floats' => [
            [1.0, 1.00, 1.000, 2.0, 1.0],
            [1.0, 2.0],
            [0,   0,    0,     1,   0],
        ];
    }

    public function test_all_null_values_returns_empty_dictionary_float(): void
    {
        $column = new FlatColumn('test_column', PhysicalType::FLOAT);
        $dictionary = new Dictionary($column);
        $indices = $dictionary->intern([null, null, null]);
        static::assertSame([], $dictionary->values());
        static::assertSame([], $indices);
    }

    public function test_all_special_float_values(): void
    {
        $column = new FlatColumn('test_column', PhysicalType::FLOAT);
        $dictionary = new Dictionary($column);
        $indices = $dictionary->intern([1.0, INF, -INF, NAN, 1.0, INF, null]);
        static::assertCount(4, $dictionary->values());
        static::assertSame([0, 1, 2, 3, 0, 1], $indices);
        static::assertSame(1.0, $dictionary->values()[0]);
        static::assertSame(INF, $dictionary->values()[1]);
        static::assertSame(-INF, $dictionary->values()[2]);
        static::assertNan($dictionary->values()[3]);
    }

    public function test_alternating_float_pattern(): void
    {
        $column = new FlatColumn('test_column', PhysicalType::FLOAT);
        $dictionary = new Dictionary($column);
        $indices = $dictionary->intern([1.1, 2.2, 1.1, 2.2, 1.1, 2.2]);
        static::assertSame([1.1, 2.2], $dictionary->values());
        static::assertSame([0, 1, 0, 1, 0, 1], $indices);
    }

    public function test_decimal_values(): void
    {
        $column = new FlatColumn('test_column', PhysicalType::FLOAT);
        $dictionary = new Dictionary($column);
        $indices = $dictionary->intern([1.23, 4.56, 7.89, 4.56, 1.23, 9.99]);
        static::assertSame([1.23, 4.56, 7.89, 9.99], $dictionary->values());
        static::assertSame([0, 1, 2, 1, 0, 3], $indices);
    }

    /**
     * @param array<null|float> $values
     * @param array<float> $expectedDictionary
     * @param array<int> $expectedIndices
     */
    #[DataProvider('float_value_types_provider')]
    public function test_different_float_types(array $values, array $expectedDictionary, array $expectedIndices): void
    {
        $column = new FlatColumn('test_column', PhysicalType::FLOAT);
        $dictionary = new Dictionary($column);
        $indices = $dictionary->intern($values);
        static::assertSame($expectedDictionary, $dictionary->values());
        static::assertSame($expectedIndices, $indices);
    }

    public function test_double_precision_values(): void
    {
        $column = new FlatColumn('test_column', PhysicalType::DOUBLE);
        $dictionary = new Dictionary($column);
        $indices = $dictionary->intern([
            1.1234567890123456,
            2.2345678901234567,
            1.1234567890123456,
        ]);
        static::assertSame([1.1234567890123456, 2.2345678901234567], $dictionary->values());
        static::assertSame([0, 1, 0], $indices);
    }

    public function test_duplicate_float_values_creates_indexed_dictionary(): void
    {
        $column = new FlatColumn('test_column', PhysicalType::FLOAT);
        $dictionary = new Dictionary($column);
        $indices = $dictionary->intern([1.5, 2.5, 3.5, 2.5, 1.5, 4.5, 3.5]);
        static::assertSame([1.5, 2.5, 3.5, 4.5], $dictionary->values());
        static::assertSame([0, 1, 2, 1, 0, 3, 2], $indices);
    }

    public function test_empty_data_returns_empty_dictionary_float(): void
    {
        $column = new FlatColumn('test_column', PhysicalType::FLOAT);
        $dictionary = new Dictionary($column);
        $indices = $dictionary->intern([]);
        static::assertSame([], $dictionary->values());
        static::assertSame([], $indices);
    }

    public function test_integer_values_as_floats(): void
    {
        $column = new FlatColumn('test_column', PhysicalType::FLOAT);
        $dictionary = new Dictionary($column);
        $indices = $dictionary->intern([1, 2, 3, 2, 1]);
        static::assertSame([1, 2, 3], $dictionary->values());
        static::assertSame([0, 1, 2, 1, 0], $indices);
    }

    public function test_large_number_of_duplicates_float(): void
    {
        $column = new FlatColumn('test_column', PhysicalType::FLOAT);
        $values = array_fill(0, 1000, 3.14159);
        $dictionary = new Dictionary($column);
        $indices = $dictionary->intern($values);
        static::assertSame([3.14159], $dictionary->values());
        static::assertSame(array_fill(0, 1000, 0), $indices);
    }

    public function test_large_number_of_unique_values_float(): void
    {
        $column = new FlatColumn('test_column', PhysicalType::FLOAT);
        $values = [];

        for ($i = 1; $i <= 1000; $i++) {
            $values[] = $i * 0.1;
        }
        $dictionary = new Dictionary($column);
        $indices = $dictionary->intern($values);
        static::assertSame($values, $dictionary->values());
        static::assertSame(array_keys($values), $indices);
    }

    public function test_maintains_first_occurrence_order_float(): void
    {
        $column = new FlatColumn('test_column', PhysicalType::FLOAT);
        $dictionary = new Dictionary($column);
        $indices = $dictionary->intern([5.5, 2.2, 8.8, 1.1, 2.2, 5.5, 9.9]);
        static::assertSame([5.5, 2.2, 8.8, 1.1, 9.9], $dictionary->values());
        static::assertSame([0, 1, 2, 3, 1, 0, 4], $indices);
    }

    public function test_mixed_nulls_and_float_values(): void
    {
        $column = new FlatColumn('test_column', PhysicalType::FLOAT);
        $dictionary = new Dictionary($column);
        $indices = $dictionary->intern([null, 1.1, null, 2.2, 1.1, null, 3.3, 2.2]);
        static::assertSame([1.1, 2.2, 3.3], $dictionary->values());
        static::assertSame([0, 1, 0, 2, 1], $indices);
    }

    public function test_mixed_positive_negative_zero(): void
    {
        $column = new FlatColumn('test_column', PhysicalType::FLOAT);
        $dictionary = new Dictionary($column);
        $indices = $dictionary->intern([1.0, -1.0, 0.0, -0.0, 1.0, -1.0]);
        static::assertSame([1.0, -1.0, 0.0, -0.0], $dictionary->values());
        static::assertSame([0, 1, 2, 3, 0, 1], $indices);
    }

    public function test_multiple_unique_float_values_creates_ordered_dictionary(): void
    {
        $column = new FlatColumn('test_column', PhysicalType::FLOAT);
        $dictionary = new Dictionary($column);
        $indices = $dictionary->intern([1.1, 2.2, 3.3, 4.4, 5.5]);
        static::assertSame([1.1, 2.2, 3.3, 4.4, 5.5], $dictionary->values());
        static::assertSame([0, 1, 2, 3, 4], $indices);
    }

    public function test_negative_float_values(): void
    {
        $column = new FlatColumn('test_column', PhysicalType::FLOAT);
        $dictionary = new Dictionary($column);
        $indices = $dictionary->intern([-1.5, -2.5, -1.5, 0.0, -2.5]);
        static::assertSame([-1.5, -2.5, 0.0], $dictionary->values());
        static::assertSame([0, 1, 0, 2, 1], $indices);
    }

    public function test_scientific_notation_values(): void
    {
        $column = new FlatColumn('test_column', PhysicalType::FLOAT);
        $dictionary = new Dictionary($column);
        $indices = $dictionary->intern([1.23e5, 4.56e-3, 7.89e10, 4.56e-3, 1.23e5]);
        static::assertSame([1.23e5, 4.56e-3, 7.89e10], $dictionary->values());
        static::assertSame([0, 1, 2, 1, 0], $indices);
    }

    public function test_serialization_handles_float_precision(): void
    {
        $column = new FlatColumn('test_column', PhysicalType::FLOAT);
        $value1 = 1.0000000001;
        $value2 = 1.0000000002;
        $dictionary = new Dictionary($column);
        $indices = $dictionary->intern([$value1, $value2, $value1]);
        static::assertCount(2, $dictionary->values());
        static::assertSame([0, 1, 0], $indices);
        static::assertSame($value1, $dictionary->values()[0]);
        static::assertSame($value2, $dictionary->values()[1]);
    }

    public function test_single_float_value_creates_single_entry_dictionary(): void
    {
        $column = new FlatColumn('test_column', PhysicalType::FLOAT);
        $dictionary = new Dictionary($column);
        $indices = $dictionary->intern([3.14]);
        static::assertSame([3.14], $dictionary->values());
        static::assertSame([0], $indices);
    }

    public function test_single_value_with_nulls_creates_single_entry_dictionary_float(): void
    {
        $column = new FlatColumn('test_column', PhysicalType::FLOAT);
        $dictionary = new Dictionary($column);
        $indices = $dictionary->intern([null, 2.5, null, 2.5, null]);
        static::assertSame([2.5], $dictionary->values());
        static::assertSame([0, 0], $indices);
    }

    public function test_special_float_values_infinity(): void
    {
        $column = new FlatColumn('test_column', PhysicalType::FLOAT);
        $dictionary = new Dictionary($column);
        $indices = $dictionary->intern([1.0, INF, -INF, 1.0, INF]);
        static::assertCount(3, $dictionary->values());
        static::assertSame([0, 1, 2, 0, 1], $indices);
        static::assertSame(1.0, $dictionary->values()[0]);
        static::assertSame(INF, $dictionary->values()[1]);
        static::assertSame(-INF, $dictionary->values()[2]);
    }

    public function test_special_float_values_nan(): void
    {
        $column = new FlatColumn('test_column', PhysicalType::FLOAT);
        $dictionary = new Dictionary($column);
        $indices = $dictionary->intern([1.0, NAN, 2.0, NAN, 1.0]);
        static::assertCount(3, $dictionary->values());
        static::assertSame([0, 1, 2, 1, 0], $indices);
        static::assertSame(1.0, $dictionary->values()[0]);
        static::assertNan($dictionary->values()[1]);
        static::assertSame(2.0, $dictionary->values()[2]);
    }

    public function test_very_large_float_values(): void
    {
        $column = new FlatColumn('test_column', PhysicalType::FLOAT);
        $dictionary = new Dictionary($column);
        $indices = $dictionary->intern([1e10, 1e20, 1e30, 1e10, 1e20]);
        static::assertSame([1e10, 1e20, 1e30], $dictionary->values());
        static::assertSame([0, 1, 2, 0, 1], $indices);
    }

    public function test_very_small_float_values(): void
    {
        $column = new FlatColumn('test_column', PhysicalType::FLOAT);
        $dictionary = new Dictionary($column);
        $indices = $dictionary->intern([1e-10, 1e-20, 1e-30, 1e-10, 1e-20]);
        static::assertSame([1e-10, 1e-20, 1e-30], $dictionary->values());
        static::assertSame([0, 1, 2, 0, 1], $indices);
    }

    public function test_zero_and_negative_zero(): void
    {
        $column = new FlatColumn('test_column', PhysicalType::FLOAT);
        $dictionary = new Dictionary($column);
        $indices = $dictionary->intern([0.0, -0.0, 0.0, -0.0]);
        static::assertCount(2, $dictionary->values());
        static::assertSame([0, 1, 0, 1], $indices);
        static::assertSame(0.0, $dictionary->values()[0]);
        static::assertSame(-0.0, $dictionary->values()[1]);
    }

    public static function object_value_types_provider(): Generator
    {
        $date1 = new DateTimeImmutable('2023-01-01');
        $date2 = new DateTimeImmutable('2023-01-02');
        $date3 = new DateTimeImmutable('2023-01-03');

        yield 'datetime objects' => [
            [$date1, $date2, $date3, $date2, $date1],
            [$date1, $date2, $date3],
            [0,      1,      2,      1,      0],
        ];

        yield 'datetime objects with nulls' => [
            [$date1, null, $date2, null, $date1],
            [$date1, $date2],
            [0, 1, 0],
        ];

        $interval1 = new DateInterval('P1D');
        $interval2 = new DateInterval('P1Y');

        yield 'date intervals' => [
            [$interval1, $interval2, $interval1, $interval2],
            [$interval1, $interval2],
            [0,          1,          0,          1],
        ];

        yield 'mixed objects' => [
            [$date1, $interval1, $date2, $interval1, $date1],
            [$date1, $interval1, $date2],
            [0,      1,          2,      1,          0],
        ];
    }

    public function test_all_null_values_returns_empty_dictionary_object(): void
    {
        $column = new FlatColumn('test_column', PhysicalType::INT64, logicalType: LogicalType::timestamp());
        $dictionary = new Dictionary($column);
        $indices = $dictionary->intern([null, null, null]);
        static::assertSame([], $dictionary->values());
        static::assertSame([], $indices);
    }

    public function test_alternating_object_pattern(): void
    {
        $column = new FlatColumn('test_column', PhysicalType::INT64, logicalType: LogicalType::timestamp());
        $date1 = new DateTimeImmutable('2023-01-01');
        $date2 = new DateTimeImmutable('2023-01-02');
        $dictionary = new Dictionary($column);
        $indices = $dictionary->intern([$date1, $date2, $date1, $date2, $date1, $date2]);
        static::assertCount(2, $dictionary->values());
        static::assertSame([0, 1, 0, 1, 0, 1], $indices);
        static::assertEquals($date1, $dictionary->values()[0]);
        static::assertEquals($date2, $dictionary->values()[1]);
    }

    public function test_date_interval_negative_values(): void
    {
        $column = new FlatColumn('test_column', PhysicalType::INT64, logicalType: LogicalType::timestamp());
        $interval1 = new DateInterval('P1D');
        $interval2 = new DateTimeImmutable('2023-01-02')->diff(new DateTimeImmutable('2023-01-01'));
        $dictionary = new Dictionary($column);
        $indices = $dictionary->intern([$interval1, $interval2, $interval1]);
        static::assertCount(2, $dictionary->values());
        static::assertSame([0, 1, 0], $indices);
        static::assertEquals($interval1, $dictionary->values()[0]);
        static::assertEquals($interval2, $dictionary->values()[1]);
    }

    public function test_date_interval_objects(): void
    {
        $column = new FlatColumn('test_column', PhysicalType::INT64, logicalType: LogicalType::timestamp());
        $interval1 = new DateInterval('P1D');
        $interval2 = new DateInterval('P1Y');
        $interval3 = new DateInterval('PT1H');
        $dictionary = new Dictionary($column);
        $indices = $dictionary->intern([
            $interval1,
            $interval2,
            $interval3,
            $interval2,
            $interval1,
        ]);
        static::assertCount(3, $dictionary->values());
        static::assertSame([0, 1, 2, 1, 0], $indices);
        static::assertEquals($interval1, $dictionary->values()[0]);
        static::assertEquals($interval2, $dictionary->values()[1]);
        static::assertEquals($interval3, $dictionary->values()[2]);
    }

    public function test_date_interval_with_complex_values(): void
    {
        $column = new FlatColumn('test_column', PhysicalType::INT64, logicalType: LogicalType::timestamp());
        $interval1 = new DateInterval('P1Y2M3DT4H5M6S');
        $interval2 = new DateInterval('P10DT2H30M');
        $dictionary = new Dictionary($column);
        $indices = $dictionary->intern([$interval1, $interval2, $interval1]);
        static::assertCount(2, $dictionary->values());
        static::assertSame([0, 1, 0], $indices);
        static::assertEquals($interval1, $dictionary->values()[0]);
        static::assertEquals($interval2, $dictionary->values()[1]);
    }

    public function test_datetime_immutable_with_different_formats(): void
    {
        $column = new FlatColumn('test_column', PhysicalType::INT64, logicalType: LogicalType::timestamp());
        $date1 = new DateTimeImmutable('2023-01-01');
        $date2 = new DateTimeImmutable('01/01/2023');
        $date3 = new DateTimeImmutable('January 1, 2023');
        $dictionary = new Dictionary($column);
        $indices = $dictionary->intern([$date1, $date2, $date3]);
        static::assertCount(1, $dictionary->values());
        static::assertSame([0, 0, 0], $indices);
        static::assertEquals($date1, $dictionary->values()[0]);
    }

    public function test_datetime_immutable_with_different_timezones(): void
    {
        $column = new FlatColumn('test_column', PhysicalType::INT64, logicalType: LogicalType::timestamp());
        $dateUTC = new DateTimeImmutable('2023-01-01 12:00:00', new DateTimeZone('UTC'));
        $dateNY = new DateTimeImmutable('2023-01-01 12:00:00', new DateTimeZone('America/New_York'));
        $dateTokyo = new DateTimeImmutable('2023-01-01 12:00:00', new DateTimeZone('Asia/Tokyo'));
        $dictionary = new Dictionary($column);
        $indices = $dictionary->intern([$dateUTC, $dateNY, $dateTokyo, $dateNY, $dateUTC]);
        static::assertCount(3, $dictionary->values());
        static::assertSame([0, 1, 2, 1, 0], $indices);
        static::assertEquals($dateUTC, $dictionary->values()[0]);
        static::assertEquals($dateNY, $dictionary->values()[1]);
        static::assertEquals($dateTokyo, $dictionary->values()[2]);
    }

    public function test_datetime_immutable_with_microseconds(): void
    {
        $column = new FlatColumn('test_column', PhysicalType::INT64, logicalType: LogicalType::timestamp());
        $date1 = new DateTimeImmutable('2023-01-01 12:00:00.123456');
        $date2 = new DateTimeImmutable('2023-01-01 12:00:00.654321');
        $dictionary = new Dictionary($column);
        $indices = $dictionary->intern([$date1, $date2, $date1]);
        static::assertCount(2, $dictionary->values());
        static::assertSame([0, 1, 0], $indices);
        static::assertEquals($date1, $dictionary->values()[0]);
        static::assertEquals($date2, $dictionary->values()[1]);
    }

    /**
     * @param array<null|object> $values
     * @param array<object> $expectedDictionary
     * @param array<int> $expectedIndices
     */
    #[DataProvider('object_value_types_provider')]
    public function test_different_object_types(array $values, array $expectedDictionary, array $expectedIndices): void
    {
        $column = new FlatColumn('test_column', PhysicalType::INT64, logicalType: LogicalType::timestamp());
        $dictionary = new Dictionary($column);
        $indices = $dictionary->intern($values);
        static::assertCount(count($expectedDictionary), $dictionary->values());
        static::assertSame($expectedIndices, $indices);

        for ($i = 0; $i < count($expectedDictionary); $i++) {
            static::assertEquals($expectedDictionary[$i], $dictionary->values()[$i]);
        }
    }

    public function test_duplicate_datetime_immutable_creates_indexed_dictionary(): void
    {
        $column = new FlatColumn('test_column', PhysicalType::INT64, logicalType: LogicalType::timestamp());
        $date1 = new DateTimeImmutable('2023-01-01');
        $date2 = new DateTimeImmutable('2023-01-02');
        $date3 = new DateTimeImmutable('2023-01-03');
        $dictionary = new Dictionary($column);
        $indices = $dictionary->intern([$date1, $date2, $date3, $date2, $date1, $date3]);
        static::assertCount(3, $dictionary->values());
        static::assertSame([0, 1, 2, 1, 0, 2], $indices);
        static::assertEquals($date1, $dictionary->values()[0]);
        static::assertEquals($date2, $dictionary->values()[1]);
        static::assertEquals($date3, $dictionary->values()[2]);
    }

    public function test_empty_data_returns_empty_dictionary_object(): void
    {
        $column = new FlatColumn('test_column', PhysicalType::INT64, logicalType: LogicalType::timestamp());
        $dictionary = new Dictionary($column);
        $indices = $dictionary->intern([]);
        static::assertSame([], $dictionary->values());
        static::assertSame([], $indices);
    }

    public function test_large_number_of_duplicate_objects(): void
    {
        $column = new FlatColumn('test_column', PhysicalType::INT64, logicalType: LogicalType::timestamp());
        $dateTime = new DateTimeImmutable('2023-01-01 12:00:00');
        $values = array_fill(0, 1000, $dateTime);
        $dictionary = new Dictionary($column);
        $indices = $dictionary->intern($values);
        static::assertCount(1, $dictionary->values());
        static::assertSame(array_fill(0, 1000, 0), $indices);
        static::assertEquals($dateTime, $dictionary->values()[0]);
    }

    public function test_large_number_of_unique_objects(): void
    {
        $column = new FlatColumn('test_column', PhysicalType::INT64, logicalType: LogicalType::timestamp());
        $values = [];

        for ($i = 0; $i < 50; $i++) {
            $values[] = new DateTimeImmutable(sprintf('2023-01-01 12:00:%02d', $i));
        }
        $dictionary = new Dictionary($column);
        $indices = $dictionary->intern($values);
        static::assertCount(50, $dictionary->values());
        static::assertSame(array_keys($values), $indices);

        for ($i = 0; $i < 50; $i++) {
            static::assertEquals($values[$i], $dictionary->values()[$i]);
        }
    }

    public function test_maintains_first_occurrence_order_object(): void
    {
        $column = new FlatColumn('test_column', PhysicalType::INT64, logicalType: LogicalType::timestamp());
        $date1 = new DateTimeImmutable('2023-01-05');
        $date2 = new DateTimeImmutable('2023-01-02');
        $date3 = new DateTimeImmutable('2023-01-08');
        $date4 = new DateTimeImmutable('2023-01-01');
        $dictionary = new Dictionary($column);
        $indices = $dictionary->intern([$date1, $date2, $date3, $date4, $date2, $date1]);
        static::assertCount(4, $dictionary->values());
        static::assertSame([0, 1, 2, 3, 1, 0], $indices);
        static::assertEquals($date1, $dictionary->values()[0]);
        static::assertEquals($date2, $dictionary->values()[1]);
        static::assertEquals($date3, $dictionary->values()[2]);
        static::assertEquals($date4, $dictionary->values()[3]);
    }

    public function test_mixed_datetime_immutable_and_date_interval(): void
    {
        $column = new FlatColumn('test_column', PhysicalType::INT64, logicalType: LogicalType::timestamp());
        $dateTime = new DateTimeImmutable('2023-01-01 12:00:00');
        $interval = new DateInterval('P1D');
        $dictionary = new Dictionary($column);
        $indices = $dictionary->intern([$dateTime, $interval, $dateTime, $interval]);
        static::assertCount(2, $dictionary->values());
        static::assertSame([0, 1, 0, 1], $indices);
        static::assertEquals($dateTime, $dictionary->values()[0]);
        static::assertEquals($interval, $dictionary->values()[1]);
    }

    public function test_mixed_nulls_and_datetime_immutable(): void
    {
        $column = new FlatColumn('test_column', PhysicalType::INT64, logicalType: LogicalType::timestamp());
        $date1 = new DateTimeImmutable('2023-01-01');
        $date2 = new DateTimeImmutable('2023-01-02');
        $date3 = new DateTimeImmutable('2023-01-03');
        $dictionary = new Dictionary($column);
        $indices = $dictionary->intern([null, $date1, null, $date2, $date1, null, $date3, $date2]);
        static::assertCount(3, $dictionary->values());
        static::assertSame([0, 1, 0, 2, 1], $indices);
        static::assertEquals($date1, $dictionary->values()[0]);
        static::assertEquals($date2, $dictionary->values()[1]);
        static::assertEquals($date3, $dictionary->values()[2]);
    }

    public function test_multiple_unique_datetime_immutable_creates_ordered_dictionary(): void
    {
        $column = new FlatColumn('test_column', PhysicalType::INT64, logicalType: LogicalType::timestamp());
        $date1 = new DateTimeImmutable('2023-01-01');
        $date2 = new DateTimeImmutable('2023-01-02');
        $date3 = new DateTimeImmutable('2023-01-03');
        $dictionary = new Dictionary($column);
        $indices = $dictionary->intern([$date1, $date2, $date3]);
        static::assertCount(3, $dictionary->values());
        static::assertSame([0, 1, 2], $indices);
        static::assertEquals($date1, $dictionary->values()[0]);
        static::assertEquals($date2, $dictionary->values()[1]);
        static::assertEquals($date3, $dictionary->values()[2]);
    }

    public function test_serialization_distinguishes_different_objects(): void
    {
        $column = new FlatColumn('test_column', PhysicalType::INT64, logicalType: LogicalType::timestamp());
        $dateTime1 = new DateTimeImmutable('2023-01-01 12:00:00');
        $dateTime2 = new DateTimeImmutable('2023-01-01 12:00:01');
        $dictionary = new Dictionary($column);
        $indices = $dictionary->intern([$dateTime1, $dateTime2]);
        static::assertCount(2, $dictionary->values());
        static::assertSame([0, 1], $indices);
        static::assertEquals($dateTime1, $dictionary->values()[0]);
        static::assertEquals($dateTime2, $dictionary->values()[1]);
    }

    public function test_serialization_preserves_object_equality(): void
    {
        $column = new FlatColumn('test_column', PhysicalType::INT64, logicalType: LogicalType::timestamp());
        $dateTime1 = new DateTimeImmutable('2023-01-01 12:00:00');
        $dateTime2 = new DateTimeImmutable('2023-01-01 12:00:00');
        $dictionary = new Dictionary($column);
        $indices = $dictionary->intern([$dateTime1, $dateTime2]);
        static::assertCount(1, $dictionary->values());
        static::assertSame([0, 0], $indices);
        static::assertEquals($dateTime1, $dictionary->values()[0]);
        static::assertEquals($dateTime2, $dictionary->values()[0]);
    }

    public function test_single_datetime_immutable_creates_single_entry_dictionary(): void
    {
        $column = new FlatColumn('test_column', PhysicalType::INT64, logicalType: LogicalType::timestamp());
        $dateTime = new DateTimeImmutable('2023-01-01 12:00:00');
        $dictionary = new Dictionary($column);
        $indices = $dictionary->intern([$dateTime]);
        static::assertCount(1, $dictionary->values());
        static::assertSame([0], $indices);
        static::assertEquals($dateTime, $dictionary->values()[0]);
    }

    public function test_single_value_with_nulls_creates_single_entry_dictionary_object(): void
    {
        $column = new FlatColumn('test_column', PhysicalType::INT64, logicalType: LogicalType::timestamp());
        $dateTime = new DateTimeImmutable('2023-01-01 12:00:00');
        $dictionary = new Dictionary($column);
        $indices = $dictionary->intern([null, $dateTime, null, $dateTime, null]);
        static::assertCount(1, $dictionary->values());
        static::assertSame([0, 0], $indices);
        static::assertEquals($dateTime, $dictionary->values()[0]);
    }
}
