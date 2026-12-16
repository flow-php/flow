<?php

declare(strict_types=1);

namespace Flow\Parquet\Tests\Unit\Reader;

use Flow\Parquet\Data\DeltaByteArrayEncoder;
use Flow\Parquet\Data\DeltaLengthByteArrayEncoder;
use Flow\Parquet\Exception\RuntimeException;
use Flow\Parquet\ParquetFile\Encodings;
use Flow\Parquet\ParquetFile\Page\Dictionary;
use Flow\Parquet\ParquetFile\Page\Header\DataPageHeader;
use Flow\Parquet\ParquetFile\Page\Header\DataPageHeaderV2;
use Flow\Parquet\ParquetFile\Schema\FlatColumn;
use Flow\Parquet\ParquetFile\Schema\Repetition;
use Flow\Parquet\Reader\ColumnDataDecoder;
use Flow\Parquet\Writer\ValueStorage\RLEBooleanValueStorage;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;

use function iterator_to_array;
use function pack;

final class ColumnDataDecoderTest extends TestCase
{
    /**
     * @return array<string, array{Encodings, string}>
     */
    public static function delta_string_pages_provider(): array
    {
        return [
            'DELTA_LENGTH_BYTE_ARRAY' => [
                Encodings::DELTA_LENGTH_BYTE_ARRAY,
                new DeltaLengthByteArrayEncoder()->encode(['axis', 'axle', '']),
            ],
            'DELTA_BYTE_ARRAY' => [
                Encodings::DELTA_BYTE_ARRAY,
                new DeltaByteArrayEncoder()->encode(['axis', 'axle', '']),
            ],
        ];
    }

    public function test_a_dictionary_encoded_page_without_a_dictionary_is_refused(): void
    {
        $this->expectException(RuntimeException::class);
        $this->expectExceptionMessageIsOrContains('Column i: dictionary-encoded page without a dictionary page');

        new ColumnDataDecoder()->decodeData(
            "\x01\x02\x00",
            FlatColumn::int32('i', Repetition::REQUIRED),
            new DataPageHeader(Encodings::RLE_DICTIONARY, Encodings::RLE, Encodings::RLE, 1),
        );
    }

    public function test_a_dictionary_index_out_of_range_is_refused(): void
    {
        $this->expectException(RuntimeException::class);
        $this->expectExceptionMessageIsOrContains(
            'Column i: dictionary index 5 is out of range, the dictionary has 1 values',
        );

        new ColumnDataDecoder()->decodeData(
            "\x03\x02\x05",
            FlatColumn::int32('i', Repetition::REQUIRED),
            new DataPageHeader(Encodings::RLE_DICTIONARY, Encodings::RLE, Encodings::RLE, 1),
            new Dictionary([7]),
        );
    }

    public function test_definition_level_above_max_in_page_v1_throws(): void
    {
        $this->expectException(RuntimeException::class);
        $this->expectExceptionMessageIsOrContains('Column i: definition level 2 is above the max 1');

        new ColumnDataDecoder()->decodeData(
            pack('V', 2) . "\x02\x02" . pack('V', 7),
            FlatColumn::int32('i'),
            new DataPageHeader(Encodings::PLAIN, Encodings::RLE, Encodings::RLE, 1),
        );
    }

    public function test_definition_level_above_max_in_page_v2_throws(): void
    {
        $this->expectException(RuntimeException::class);
        $this->expectExceptionMessageIsOrContains('Column i: definition level 2 is above the max 1');

        new ColumnDataDecoder()->decodeDataV2(
            '',
            "\x02\x02",
            pack('V', 7),
            FlatColumn::int32('i'),
            new DataPageHeaderV2(1, 0, 1, Encodings::PLAIN, 2, 0, false, null),
        );
    }

    public function test_page_v2_skips_repetition_bytes_of_a_column_without_repetition(): void
    {
        $values = new ColumnDataDecoder()->decodeDataV2(
            "\x06\x00",
            "\x03\x05",
            pack('V', 7) . pack('V', 9),
            FlatColumn::int32('i'),
            new DataPageHeaderV2(3, 1, 3, Encodings::PLAIN, 2, 2, false, null),
        );

        static::assertSame([1, 0, 1], $values->definitionLevels());
        static::assertSame([0, 0, 0], $values->repetitionLevels());
        static::assertSame([7, 9], $values->rawValues());
    }

    #[DataProvider('delta_string_pages_provider')]
    public function test_delta_string_page_v1_decodes(Encodings $encoding, string $buffer): void
    {
        static::assertSame(
            ['axis', 'axle', ''],
            iterator_to_array(
                new ColumnDataDecoder()
                    ->decodeData(
                        $buffer,
                        FlatColumn::string('s', Repetition::REQUIRED),
                        new DataPageHeader($encoding, Encodings::RLE, Encodings::RLE, 3),
                    )
                    ->rawValues(),
                false,
            ),
        );
    }

    #[DataProvider('delta_string_pages_provider')]
    public function test_delta_string_page_v2_decodes(Encodings $encoding, string $buffer): void
    {
        static::assertSame(
            ['axis', 'axle', ''],
            iterator_to_array(
                new ColumnDataDecoder()
                    ->decodeDataV2(
                        '',
                        '',
                        $buffer,
                        FlatColumn::string('s', Repetition::REQUIRED),
                        new DataPageHeaderV2(3, 0, 3, $encoding, 0, 0, false, null),
                    )
                    ->rawValues(),
                false,
            ),
        );
    }

    public function test_an_rle_boolean_page_v1_decodes(): void
    {
        $column = FlatColumn::boolean('b', Repetition::REQUIRED);
        $storage = new RLEBooleanValueStorage();
        $storage->addValues($column, [true, false, true]);

        static::assertSame(
            [true, false, true],
            iterator_to_array(
                new ColumnDataDecoder()
                    ->decodeData(
                        $storage->getBuffer(),
                        $column,
                        new DataPageHeader(Encodings::RLE, Encodings::RLE, Encodings::RLE, 3),
                    )
                    ->rawValues(),
                false,
            ),
        );
    }

    public function test_an_rle_boolean_page_v2_decodes(): void
    {
        $column = FlatColumn::boolean('b', Repetition::REQUIRED);
        $storage = new RLEBooleanValueStorage();
        $storage->addValues($column, [true, false, true]);

        static::assertSame(
            [true, false, true],
            iterator_to_array(
                new ColumnDataDecoder()
                    ->decodeDataV2(
                        '',
                        '',
                        $storage->getBuffer(),
                        $column,
                        new DataPageHeaderV2(3, 0, 3, Encodings::RLE, 0, 0, false, null),
                    )
                    ->rawValues(),
                false,
            ),
        );
    }
}
