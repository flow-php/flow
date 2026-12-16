<?php

declare(strict_types=1);

namespace Flow\Parquet\Tests\Unit\ParquetFile\Data\Converter;

use Flow\Parquet\Exception\RuntimeException;
use Flow\Parquet\ParquetFile\Data\Converter\Float16Converter;
use Flow\Parquet\ParquetFile\Schema;
use Flow\Parquet\ParquetFile\Schema\FlatColumn;
use Flow\Parquet\ParquetFile\Schema\LogicalType;
use Flow\Parquet\ParquetFile\Schema\PhysicalType;
use Flow\Parquet\Reader;
use Flow\Parquet\Tests\Context\MemoryParquetFile;
use Flow\Parquet\Writer;
use PHPUnit\Framework\Attributes\TestWith;
use PHPUnit\Framework\TestCase;

use function array_map;
use function var_export;

use const INF;
use const NAN;

final class Float16ConverterTest extends TestCase
{
    #[TestWith(["\x00\x3C", '1.0'])]
    #[TestWith(["\x00\xC0", '-2.0'])]
    #[TestWith(["\x00\x00", '0.0'])]
    #[TestWith(["\x00\x80", '-0.0'])]
    #[TestWith(["\x01\x00", '5.960464477539063E-8'])]
    #[TestWith(["\xFF\x03", '6.097555160522461E-5'])]
    #[TestWith(["\x00\x04", '6.103515625E-5'])]
    #[TestWith(["\xFF\x7B", '65504.0'])]
    #[TestWith(["\x00\x7C", 'INF'])]
    #[TestWith(["\x00\xFC", '-INF'])]
    #[TestWith(["\x00\x7E", 'NAN'])]
    public function test_two_bytes_decode_to_a_float(string $bytes, string $float): void
    {
        static::assertSame($float, var_export(new Float16Converter()->fromParquetType($bytes), true));
    }

    #[TestWith([1.0, "\x00\x3C"])]
    #[TestWith([2, "\x00\x40"])]
    #[TestWith([-0.0, "\x00\x80"])]
    #[TestWith([0.0, "\x00\x00"])]
    #[TestWith([65504.0, "\xFF\x7B"])]
    #[TestWith([65519.0, "\xFF\x7B"])]
    #[TestWith([65520.0, "\x00\x7C"])]
    #[TestWith([1.0e6, "\x00\x7C"])]
    #[TestWith([-1.0e6, "\x00\xFC"])]
    #[TestWith([INF, "\x00\x7C"])]
    #[TestWith([-INF, "\x00\xFC"])]
    #[TestWith([NAN, "\x00\x7E"])]
    #[TestWith([1.0009765625, "\x01\x3C"])]
    #[TestWith([1.00048828125, "\x00\x3C"])]
    #[TestWith([1.00146484375, "\x02\x3C"])]
    #[TestWith([5.9604644775390625E-8, "\x01\x00"])]
    #[TestWith([2.98023223876953125E-8, "\x00\x00"])]
    #[TestWith([8.940696716308594E-8, "\x02\x00"])]
    #[TestWith([6.10053539276123046875E-5, "\x00\x04"])]
    #[TestWith([1.0e-10, "\x00\x00"])]
    public function test_a_float_encodes_to_two_bytes_rounding_to_nearest_even(float|int $float, string $bytes): void
    {
        static::assertSame($bytes, new Float16Converter()->toParquetType($float));
    }

    public function test_reading_other_than_two_bytes_is_refused(): void
    {
        $this->expectException(RuntimeException::class);
        $this->expectExceptionMessageIsOrContains('FLOAT16 must be read as 2 bytes from Parquet file');

        new Float16Converter()->fromParquetType("\x00\x3C\x00");
    }

    public function test_writing_a_string_is_refused(): void
    {
        $this->expectException(RuntimeException::class);
        $this->expectExceptionMessageIsOrContains('FLOAT16 must be written as a float or an int, got string');

        new Float16Converter()->toParquetType('1.0');
    }

    public function test_floats_written_to_a_float16_column_are_read_back(): void
    {
        static::assertSame(
            ['1.0', '-2.5', 'NULL', '-0.0', 'INF', 'NAN', '65504.0', '0.0999755859375'],
            array_map(
                static fn(mixed $value): string => var_export($value, true),
                MemoryParquetFile::column(
                    Reader::php(),
                    MemoryParquetFile::written(
                        Writer::php(),
                        Schema::with(
                            new FlatColumn(
                                'x',
                                PhysicalType::FIXED_LEN_BYTE_ARRAY,
                                logicalType: new LogicalType(LogicalType::FLOAT16),
                                typeLength: 2,
                            ),
                        ),
                        array_map(static fn(?float $x): array => ['x' => $x], [
                            1.0,
                            -2.5,
                            null,
                            -0.0,
                            INF,
                            NAN,
                            65504.0,
                            0.1,
                        ]),
                    ),
                    'x',
                ),
            ),
        );
    }
}
