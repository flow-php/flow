<?php

declare(strict_types=1);

namespace Flow\Parquet\Tests\Unit\Data;

use Flow\Parquet\BinaryReader\BinaryBufferReader;
use Flow\Parquet\Data\AlpDecoder;
use Flow\Parquet\Exception\RuntimeException;
use Flow\Parquet\ParquetFile\Schema\PhysicalType;
use Generator;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;

use function chr;
use function pack;
use function str_repeat;

final class AlpDecoderTest extends TestCase
{
    /**
     * @return Generator<string, array{string, PhysicalType, int, string}>
     */
    public static function invalid_pages(): Generator
    {
        $page = static fn(int $vectorSizeLog, int $numElements, string $body): string => (
            pack('CCCl', 0, 0, $vectorSizeLog, $numElements) . $body
        );
        $doubleVector = static fn(int $exponent, int $factor, int $exceptions, int $bitWidth, string $data): string => (
            pack('CCv', $exponent, $factor, $exceptions) . pack('P', 0) . chr($bitWidth) . $data
        );

        yield 'short header' => [
            "\x00\x01\x02",
            PhysicalType::DOUBLE,
            1,
            'expected at least 7 bytes for header, got 3',
        ];
        yield 'negative num_elements' => [$page(3, -1, ''), PhysicalType::DOUBLE, 1, 'num_elements -1 must be >= 0'];
        yield 'log_vector_size overflow' => [
            $page(64, 1, ''),
            PhysicalType::DOUBLE,
            1,
            'log_vector_size 64 too large to represent a vector size',
        ];
        yield 'small vector size' => [
            $page(2, 1, pack('V', 4) . str_repeat("\x00", 8)),
            PhysicalType::DOUBLE,
            1,
            'log_vector_size 2 below min 3',
        ];
        yield 'big vector size' => [
            $page(16, 1, pack('V', 4) . str_repeat("\x00", 8)),
            PhysicalType::DOUBLE,
            1,
            'log_vector_size 16 exceeds max 15',
        ];
        yield 'integer encoding' => [
            pack('CCCl', 0, 1, 3, 1) . pack('V', 4) . str_repeat("\x00", 8),
            PhysicalType::DOUBLE,
            1,
            'unsupported integer encoding 1',
        ];
        yield 'compression mode' => [
            pack('CCCl', 1, 0, 3, 1) . pack('V', 4) . str_repeat("\x00", 8),
            PhysicalType::DOUBLE,
            1,
            'unsupported compression mode 1',
        ];
        yield 'num_elements above num_values' => [
            $page(3, 5, pack('V', 4) . str_repeat("\x00", 8)),
            PhysicalType::FLOAT,
            2,
            'header num_elements 5 exceeds page num_values 2',
        ];
        yield 'short offsets section' => [
            $page(3, 9, pack('V', 4)),
            PhysicalType::FLOAT,
            9,
            'expected at least 8 bytes for 2 offsets, got 4',
        ];
        yield 'vector offset mismatch' => [
            $page(3, 1, pack('V', 8) . $doubleVector(0, 0, 0, 0, '')),
            PhysicalType::DOUBLE,
            1,
            'vector offset 8 at index 0 does not match expected 4',
        ];
        yield 'vector end offset beyond the page' => [
            $page(3, 9, pack('VV', 8, 200) . $doubleVector(0, 0, 0, 0, '')),
            PhysicalType::DOUBLE,
            9,
            'vector offset 200 out of bounds at index 0',
        ];
        yield 'vector metadata too short' => [
            $page(3, 1, pack('V', 4) . 'abc'),
            PhysicalType::DOUBLE,
            1,
            'vector metadata too short, expected at least 13 bytes, got 3',
        ];
        yield 'exponent above max f64' => [
            $page(3, 1, pack('V', 4) . $doubleVector(19, 0, 0, 0, '')),
            PhysicalType::DOUBLE,
            1,
            'exponent 19 exceeds max 18',
        ];
        yield 'exponent above max f32' => [
            $page(3, 1, pack('V', 4) . pack('CCv', 11, 0, 0) . pack('V', 0) . chr(0)),
            PhysicalType::FLOAT,
            1,
            'exponent 11 exceeds max 10',
        ];
        yield 'factor above exponent' => [
            $page(3, 1, pack('V', 4) . $doubleVector(2, 3, 0, 0, '')),
            PhysicalType::DOUBLE,
            1,
            'factor 3 exceeds exponent 2',
        ];
        yield 'exceptions above num_elements' => [
            $page(3, 1, pack('V', 4) . $doubleVector(0, 0, 2, 0, '')),
            PhysicalType::DOUBLE,
            1,
            'num_exceptions 2 exceeds vector num_elements 1',
        ];
        yield 'bit width above value width' => [
            $page(3, 1, pack('V', 4) . $doubleVector(0, 0, 0, 65, '')),
            PhysicalType::DOUBLE,
            1,
            'bit width 65 exceeds 64',
        ];
        yield 'vector data too short' => [
            $page(3, 1, pack('V', 4) . $doubleVector(0, 0, 0, 8, '')),
            PhysicalType::DOUBLE,
            1,
            'vector data too short, expected at least 14 bytes, got 13',
        ];
        yield 'vector data too long' => [
            $page(3, 1, pack('V', 4) . $doubleVector(0, 0, 0, 0, "\x00")),
            PhysicalType::DOUBLE,
            1,
            'vector data too long, expected 13 bytes, got 14',
        ];
        yield 'exception position out of bounds' => [
            $page(3, 1, pack('V', 4) . $doubleVector(0, 0, 1, 0, pack('v', 1) . pack('P', 0))),
            PhysicalType::DOUBLE,
            1,
            'exception position 1 out of bounds for vector length 1',
        ];
        yield 'unsupported physical type' => [$page(3, 1, ''), PhysicalType::INT32, 1, 'ALP does not support INT32'];
    }

    #[DataProvider('invalid_pages')]
    public function test_an_invalid_page_is_refused_like_arrow_rs(
        string $page,
        PhysicalType $type,
        int $valuesCount,
        string $message,
    ): void {
        $this->expectException(RuntimeException::class);
        $this->expectExceptionMessageIsOrContains('Invalid ALP page: ' . $message);

        new AlpDecoder()->decode(new BinaryBufferReader($page), $type, $valuesCount);
    }

    public function test_a_vector_of_zero_bit_width_repeats_its_frame_of_reference(): void
    {
        static::assertSame(
            [0.0, 0.0, 0.0, 0.0],
            new AlpDecoder()->decode(
                new BinaryBufferReader(pack('CCCl', 0, 0, 3, 4) . pack('V', 4) . str_repeat("\x00", 13)),
                PhysicalType::DOUBLE,
                4,
            ),
        );
    }

    public function test_doubles_add_the_frame_of_reference_and_scale_by_their_exponent_and_factor(): void
    {
        static::assertSame(
            [100.0 * 0.01, 101.0 * 0.01, 103.0 * 0.01],
            new AlpDecoder()->decode(
                new BinaryBufferReader(
                    pack('CCCl', 0, 0, 3, 3) . pack('V', 4) . pack('CCv', 2, 0, 0) . pack('P', 100) . chr(2) . "\x34",
                ),
                PhysicalType::DOUBLE,
                3,
            ),
        );
    }

    public function test_exceptions_replace_the_values_at_their_positions(): void
    {
        static::assertSame(
            [5.0, 2.5, 5.0],
            new AlpDecoder()->decode(
                new BinaryBufferReader(
                    pack('CCCl', 0, 0, 3, 3)
                        . pack('V', 4)
                        . pack('CCv', 0, 0, 1)
                        . pack('P', 5)
                        . chr(0)
                        . pack('v', 1)
                        . pack('e', 2.5),
                ),
                PhysicalType::DOUBLE,
                3,
            ),
        );
    }

    public function test_floats_are_computed_in_float32_like_arrow_rs(): void
    {
        static::assertSame(
            [0.30000001192092896],
            new AlpDecoder()->decode(
                new BinaryBufferReader(
                    pack('CCCl', 0, 0, 3, 1) . pack('V', 4) . pack('CCv', 1, 0, 0) . pack('V', 3) . chr(0),
                ),
                PhysicalType::FLOAT,
                1,
            ),
        );
    }

    public function test_a_negative_frame_of_reference_wraps_like_arrow_rs(): void
    {
        static::assertSame(
            [-2.0, -1.0],
            new AlpDecoder()->decode(
                new BinaryBufferReader(
                    pack('CCCl', 0, 0, 3, 2) . pack('V', 4) . pack('CCv', 0, 0, 0) . pack('q', -2) . chr(1) . "\x02",
                ),
                PhysicalType::DOUBLE,
                2,
            ),
        );
    }
}
