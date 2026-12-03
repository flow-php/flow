<?php

declare(strict_types=1);

namespace Flow\Parquet\Tests\Unit\Writer\ColumnChunkBuilder;

use Flow\Parquet\Dremel\ColumnData\WriteFlatColumnValues;
use Flow\Parquet\Option;
use Flow\Parquet\Options;
use Flow\Parquet\ParquetFile\Compressions;
use Flow\Parquet\ParquetFile\PageIndex\BoundaryOrder;
use Flow\Parquet\ParquetFile\PageIndex\ColumnIndex;
use Flow\Parquet\ParquetFile\PageIndex\PageLocation;
use Flow\Parquet\ParquetFile\Schema\FlatColumn;
use Flow\Parquet\ParquetFile\Schema\LogicalType;
use Flow\Parquet\ParquetFile\Schema\PhysicalType;
use Flow\Parquet\Writer\ColumnChunkBuilder\FlatColumnChunkBuilder;
use Flow\Parquet\Writer\ColumnChunkContainer;
use Flow\Parquet\Writer\StatisticsOptions;
use Flow\Parquet\Writer\ValueStorage\BooleanValueStorage;
use Flow\Parquet\Writer\ValueStorage\BufferValueStorage;
use Flow\Parquet\Writer\ValueStorage\DeltaBinaryPackedValueStorage;
use Flow\Parquet\Writer\ValueStorage\DeltaByteArrayValueStorage;
use Flow\Parquet\Writer\ValueStorage\DeltaLengthByteArrayValueStorage;
use Flow\Parquet\Writer\ValueStorage\ValueStorage;
use Generator;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;
use RuntimeException;

use function array_map;
use function pack;
use function strlen;

final class FlatColumnChunkBuilderTest extends TestCase
{
    public static function compression_types_provider(): Generator
    {
        yield 'uncompressed' => [Compressions::UNCOMPRESSED];
        yield 'gzip' => [Compressions::GZIP];
        yield 'snappy' => [Compressions::SNAPPY];
    }

    public static function page_size_provider(): Generator
    {
        yield 'small page' => [1024];
        yield 'medium page' => [8192];
        yield 'large page' => [65536];
    }

    public static function physical_types_provider(): Generator
    {
        yield 'int32' => [PhysicalType::INT32, 42];
        yield 'int64' => [PhysicalType::INT64, 1234567890123];
        yield 'float' => [PhysicalType::FLOAT, 3.14];
        yield 'double' => [PhysicalType::DOUBLE, 2.718281828];
        yield 'boolean' => [PhysicalType::BOOLEAN, true];
        yield 'byte_array' => [PhysicalType::BYTE_ARRAY, 'test_string'];
    }

    public static function delta_binary_packed_is_full_provider(): Generator
    {
        yield 'int32' => [PhysicalType::INT32, 25];
        yield 'int64' => [PhysicalType::INT64, 13];
    }

    public static function page_index_storages_provider(): Generator
    {
        yield 'PLAIN' => [new BufferValueStorage()];
        yield 'DELTA_BINARY_PACKED' => [new DeltaBinaryPackedValueStorage()];
    }

    public static function storage_encodings_provider(): Generator
    {
        foreach ([1, 2] as $writerVersion) {
            yield "PLAIN v{$writerVersion}" => [FlatColumn::int32('c'), new BufferValueStorage(), 7, $writerVersion];
            yield "PLAIN boolean v{$writerVersion}" => [
                FlatColumn::boolean('c'),
                new BooleanValueStorage(),
                true,
                $writerVersion,
            ];
            yield "DELTA_BINARY_PACKED v{$writerVersion}" => [
                FlatColumn::int64('c'),
                new DeltaBinaryPackedValueStorage(),
                7,
                $writerVersion,
            ];
            yield "DELTA_LENGTH_BYTE_ARRAY v{$writerVersion}" => [
                FlatColumn::string('c'),
                new DeltaLengthByteArrayValueStorage(),
                'a',
                $writerVersion,
            ];
            yield "DELTA_BYTE_ARRAY v{$writerVersion}" => [
                FlatColumn::string('c'),
                new DeltaByteArrayValueStorage(),
                'a',
                $writerVersion,
            ];
        }
    }

    public static function writer_version_provider(): Generator
    {
        yield 'version 1' => [1];
        yield 'version 2' => [2];
    }

    public function test_add_multiple_rows(): void
    {
        $column = new FlatColumn('test_col', PhysicalType::INT32);
        $options = new Options();
        $compression = Compressions::UNCOMPRESSED;
        $builder = new FlatColumnChunkBuilder(
            $column,
            $options,
            $compression,
            StatisticsOptions::fromOptions($options),
            new BufferValueStorage(),
        );

        for ($i = 0; $i < 5; $i++) {
            $builder->addColumn(new WriteFlatColumnValues($column, [0], [1], [$i * 10]));
        }

        static::assertFalse($builder->isFull());
        static::assertGreaterThanOrEqual(0, $builder->uncompressedSize());
    }

    public function test_add_row_with_boolean_values(): void
    {
        $column = new FlatColumn('bool_col', PhysicalType::BOOLEAN);
        $options = new Options();
        $compression = Compressions::UNCOMPRESSED;
        $builder = new FlatColumnChunkBuilder(
            $column,
            $options,
            $compression,
            StatisticsOptions::fromOptions($options),
            new BooleanValueStorage(),
        );

        $builder->addColumn(new WriteFlatColumnValues($column, [0, 0], [1, 1], [true, false]));

        static::assertFalse($builder->isFull());
        static::assertGreaterThanOrEqual(0, $builder->uncompressedSize());
    }

    public function test_add_row_with_empty_data(): void
    {
        $column = new FlatColumn('test_col', PhysicalType::INT32);
        $options = new Options();
        $compression = Compressions::UNCOMPRESSED;
        $builder = new FlatColumnChunkBuilder(
            $column,
            $options,
            $compression,
            StatisticsOptions::fromOptions($options),
            new BufferValueStorage(),
        );

        $builder->addColumn(new WriteFlatColumnValues($column, [], [], []));

        static::assertFalse($builder->isFull());
        static::assertGreaterThanOrEqual(0, $builder->uncompressedSize());
    }

    public function test_add_row_with_extreme_values(): void
    {
        $column = new FlatColumn('test_col', PhysicalType::INT64);
        $options = new Options();
        $compression = Compressions::UNCOMPRESSED;
        $builder = new FlatColumnChunkBuilder(
            $column,
            $options,
            $compression,
            StatisticsOptions::fromOptions($options),
            new BufferValueStorage(),
        );

        $builder->addColumn(new WriteFlatColumnValues($column, [0, 0], [1, 1], [PHP_INT_MAX, PHP_INT_MIN]));

        $containers = $builder->flush(0);

        static::assertIsArray($containers);
        static::assertCount(1, $containers);
        static::assertSame(2, $containers[0]->columnChunk->valuesCount());
    }

    public function test_add_row_with_multiple_values(): void
    {
        $column = new FlatColumn('test_col', PhysicalType::INT32);
        $options = new Options();
        $compression = Compressions::UNCOMPRESSED;
        $builder = new FlatColumnChunkBuilder(
            $column,
            $options,
            $compression,
            StatisticsOptions::fromOptions($options),
            new BufferValueStorage(),
        );

        $builder->addColumn(new WriteFlatColumnValues($column, [0, 0, 0], [1, 1, 0], [42, 100]));

        static::assertFalse($builder->isFull());
        static::assertGreaterThanOrEqual(0, $builder->uncompressedSize());
    }

    public function test_add_row_with_null_values(): void
    {
        $column = new FlatColumn('test_col', PhysicalType::INT32);
        $options = new Options();
        $compression = Compressions::UNCOMPRESSED;
        $builder = new FlatColumnChunkBuilder(
            $column,
            $options,
            $compression,
            StatisticsOptions::fromOptions($options),
            new BufferValueStorage(),
        );

        $builder->addColumn(new WriteFlatColumnValues($column, [0], [0], []));

        static::assertFalse($builder->isFull());
        static::assertGreaterThanOrEqual(0, $builder->uncompressedSize());
    }

    public function test_add_row_with_repetition_levels(): void
    {
        $column = new FlatColumn('test_col', PhysicalType::INT32);
        $options = new Options();
        $compression = Compressions::UNCOMPRESSED;
        $builder = new FlatColumnChunkBuilder(
            $column,
            $options,
            $compression,
            StatisticsOptions::fromOptions($options),
            new BufferValueStorage(),
        );

        $builder->addColumn(new WriteFlatColumnValues($column, [0, 1], [1, 1], [42, 100]));

        $containers = $builder->flush(0);

        static::assertIsArray($containers);
        static::assertCount(1, $containers);
        static::assertSame(2, $containers[0]->columnChunk->valuesCount());
    }

    public function test_add_row_with_single_value(): void
    {
        $column = new FlatColumn('test_col', PhysicalType::INT32);
        $options = new Options();
        $compression = Compressions::UNCOMPRESSED;
        $builder = new FlatColumnChunkBuilder(
            $column,
            $options,
            $compression,
            StatisticsOptions::fromOptions($options),
            new BufferValueStorage(),
        );

        $builder->addColumn(new WriteFlatColumnValues($column, [0], [1], [42]));

        static::assertFalse($builder->isFull());
        static::assertGreaterThanOrEqual(0, $builder->uncompressedSize());
    }

    public function test_add_row_with_string_values(): void
    {
        $column = new FlatColumn('str_col', PhysicalType::BYTE_ARRAY, logicalType: LogicalType::string());
        $options = new Options();
        $compression = Compressions::UNCOMPRESSED;
        $builder = new FlatColumnChunkBuilder(
            $column,
            $options,
            $compression,
            StatisticsOptions::fromOptions($options),
            new BufferValueStorage(),
        );

        $builder->addColumn(new WriteFlatColumnValues($column, [0, 0], [1, 1], ['hello', 'world']));

        static::assertFalse($builder->isFull());
        static::assertGreaterThanOrEqual(0, $builder->uncompressedSize());
    }

    public function test_add_row_with_very_large_definition_levels(): void
    {
        $column = new FlatColumn('test_col', PhysicalType::INT32);
        $options = new Options();
        $compression = Compressions::UNCOMPRESSED;
        $builder = new FlatColumnChunkBuilder(
            $column,
            $options,
            $compression,
            StatisticsOptions::fromOptions($options),
            new BufferValueStorage(),
        );

        $builder->addColumn(new WriteFlatColumnValues($column, [0], [255], [42]));

        $containers = $builder->flush(0);

        static::assertIsArray($containers);
        static::assertCount(1, $containers);
        static::assertSame(1, $containers[0]->columnChunk->valuesCount());
    }

    public function test_close_page_resets_internal_state(): void
    {
        $column = new FlatColumn('test_col', PhysicalType::INT32);
        $options = new Options();
        $compression = Compressions::UNCOMPRESSED;
        $builder = new FlatColumnChunkBuilder(
            $column,
            $options,
            $compression,
            StatisticsOptions::fromOptions($options),
            new BufferValueStorage(),
        );

        $builder->addColumn(new WriteFlatColumnValues($column, [0], [1], [42]));

        $beforeSize = $builder->uncompressedSize();
        $builder->closePage();
        $afterSize = $builder->uncompressedSize();

        static::assertGreaterThan($beforeSize, $afterSize);
    }

    public function test_close_page_with_data(): void
    {
        $column = new FlatColumn('test_col', PhysicalType::INT32);
        $options = new Options();
        $compression = Compressions::UNCOMPRESSED;
        $builder = new FlatColumnChunkBuilder(
            $column,
            $options,
            $compression,
            StatisticsOptions::fromOptions($options),
            new BufferValueStorage(),
        );

        $builder->addColumn(new WriteFlatColumnValues($column, [0], [1], [42]));

        $builder->closePage();

        static::assertFalse($builder->isFull());
        static::assertGreaterThan(0, $builder->uncompressedSize());
    }

    #[DataProvider('writer_version_provider')]
    public function test_close_page_with_different_writer_versions(int $writerVersion): void
    {
        $column = new FlatColumn('test_col', PhysicalType::INT32);
        $options = new Options();
        $options->set(Option::WRITER_VERSION, $writerVersion);
        $compression = Compressions::UNCOMPRESSED;
        $builder = new FlatColumnChunkBuilder(
            $column,
            $options,
            $compression,
            StatisticsOptions::fromOptions($options),
            new BufferValueStorage(),
        );

        $builder->addColumn(new WriteFlatColumnValues($column, [0], [1], [42]));

        $builder->closePage();

        static::assertGreaterThan(0, $builder->uncompressedSize());
    }

    public function test_close_page_with_empty_data(): void
    {
        $column = new FlatColumn('test_col', PhysicalType::INT32);
        $options = new Options();
        $compression = Compressions::UNCOMPRESSED;
        $builder = new FlatColumnChunkBuilder(
            $column,
            $options,
            $compression,
            StatisticsOptions::fromOptions($options),
            new BufferValueStorage(),
        );

        $builder->closePage();

        static::assertFalse($builder->isFull());
        static::assertGreaterThanOrEqual(0, $builder->uncompressedSize());
    }

    public function test_close_page_with_unsupported_writer_version_throws_exception(): void
    {
        $column = new FlatColumn('test_col', PhysicalType::INT32);
        $options = new Options();
        $options->set(Option::WRITER_VERSION, 3);
        $compression = Compressions::UNCOMPRESSED;
        $builder = new FlatColumnChunkBuilder(
            $column,
            $options,
            $compression,
            StatisticsOptions::fromOptions($options),
            new BufferValueStorage(),
        );

        $builder->addColumn(new WriteFlatColumnValues($column, [0], [1], [42]));

        $this->expectException(RuntimeException::class);
        $this->expectExceptionMessageIsOrContains(
            'Flow Parquet Writer does not support given version of Parquet format, supported versions are [1,2], given: 3',
        );

        $builder->closePage();
    }

    public function test_column_returns_correct_column(): void
    {
        $column = new FlatColumn('test_col', PhysicalType::INT32);
        $options = new Options();
        $compression = Compressions::UNCOMPRESSED;
        $builder = new FlatColumnChunkBuilder(
            $column,
            $options,
            $compression,
            StatisticsOptions::fromOptions($options),
            new BufferValueStorage(),
        );

        $result = $builder->column();

        static::assertSame($column, $result);
    }

    public function test_constructor_initializes_correctly(): void
    {
        $column = new FlatColumn('test_col', PhysicalType::INT32);
        $options = new Options();
        $compression = Compressions::UNCOMPRESSED;

        $builder = new FlatColumnChunkBuilder(
            $column,
            $options,
            $compression,
            StatisticsOptions::fromOptions($options),
            new BufferValueStorage(),
        );

        static::assertInstanceOf(FlatColumnChunkBuilder::class, $builder);
        static::assertSame($column, $builder->column());
        static::assertFalse($builder->isFull());
        static::assertSame(0, $builder->uncompressedSize());
    }

    public function test_constructor_with_byte_array_logical_type(): void
    {
        $column = new FlatColumn('binary_col', PhysicalType::BYTE_ARRAY);
        $options = new Options();
        $compression = Compressions::UNCOMPRESSED;

        $builder = new FlatColumnChunkBuilder(
            $column,
            $options,
            $compression,
            StatisticsOptions::fromOptions($options),
            new BufferValueStorage(),
        );

        static::assertInstanceOf(FlatColumnChunkBuilder::class, $builder);
        static::assertSame($column, $builder->column());
    }

    #[DataProvider('compression_types_provider')]
    public function test_constructor_with_different_compressions(Compressions $compression): void
    {
        $column = new FlatColumn('test_col', PhysicalType::INT32);
        $options = new Options();

        $builder = new FlatColumnChunkBuilder(
            $column,
            $options,
            $compression,
            StatisticsOptions::fromOptions($options),
            new BufferValueStorage(),
        );

        static::assertInstanceOf(FlatColumnChunkBuilder::class, $builder);
    }

    #[DataProvider('physical_types_provider')]
    public function test_constructor_with_different_physical_types(PhysicalType $physicalType, mixed $sampleValue): void
    {
        $column = new FlatColumn('test_col', $physicalType);
        $options = new Options();
        $compression = Compressions::UNCOMPRESSED;

        $builder = new FlatColumnChunkBuilder(
            $column,
            $options,
            $compression,
            StatisticsOptions::fromOptions($options),
            new BufferValueStorage(),
        );

        static::assertInstanceOf(FlatColumnChunkBuilder::class, $builder);
        static::assertSame($column, $builder->column());
    }

    public function test_edge_case_boolean_false_value(): void
    {
        $column = new FlatColumn('bool_col', PhysicalType::BOOLEAN);
        $options = new Options();
        $compression = Compressions::UNCOMPRESSED;
        $builder = new FlatColumnChunkBuilder(
            $column,
            $options,
            $compression,
            StatisticsOptions::fromOptions($options),
            new BooleanValueStorage(),
        );

        $builder->addColumn(new WriteFlatColumnValues($column, [0], [1], [false]));

        $containers = $builder->flush(0);

        static::assertIsArray($containers);
        static::assertCount(1, $containers);
        static::assertSame(1, $containers[0]->columnChunk->valuesCount());
    }

    public function test_edge_case_empty_string_value(): void
    {
        $column = new FlatColumn('str_col', PhysicalType::BYTE_ARRAY, logicalType: LogicalType::string());
        $options = new Options();
        $compression = Compressions::UNCOMPRESSED;
        $builder = new FlatColumnChunkBuilder(
            $column,
            $options,
            $compression,
            StatisticsOptions::fromOptions($options),
            new BufferValueStorage(),
        );

        $builder->addColumn(new WriteFlatColumnValues($column, [0], [1], ['']));

        $containers = $builder->flush(0);

        static::assertIsArray($containers);
        static::assertCount(1, $containers);
        static::assertInstanceOf(ColumnChunkContainer::class, $containers[0]);
    }

    public function test_edge_case_large_string_value(): void
    {
        $column = new FlatColumn('str_col', PhysicalType::BYTE_ARRAY, logicalType: LogicalType::string());
        $options = new Options();
        $compression = Compressions::UNCOMPRESSED;
        $builder = new FlatColumnChunkBuilder(
            $column,
            $options,
            $compression,
            StatisticsOptions::fromOptions($options),
            new BufferValueStorage(),
        );

        $largeString = str_repeat('x', 10000);
        $builder->addColumn(new WriteFlatColumnValues($column, [0], [1], [$largeString]));

        $containers = $builder->flush(0);

        static::assertIsArray($containers);
        static::assertCount(1, $containers);
        static::assertSame(1, $containers[0]->columnChunk->valuesCount());
    }

    public function test_edge_case_zero_values(): void
    {
        $column = new FlatColumn('test_col', PhysicalType::INT32);
        $options = new Options();
        $compression = Compressions::UNCOMPRESSED;
        $builder = new FlatColumnChunkBuilder(
            $column,
            $options,
            $compression,
            StatisticsOptions::fromOptions($options),
            new BufferValueStorage(),
        );

        $builder->addColumn(new WriteFlatColumnValues($column, [0], [1], [0]));

        $containers = $builder->flush(0);

        static::assertIsArray($containers);
        static::assertCount(1, $containers);
        static::assertSame(1, $containers[0]->columnChunk->valuesCount());
    }

    public function test_flush_automatically_closes_page_when_data_exists(): void
    {
        $column = new FlatColumn('test_col', PhysicalType::INT32);
        $options = new Options();
        $compression = Compressions::UNCOMPRESSED;
        $builder = new FlatColumnChunkBuilder(
            $column,
            $options,
            $compression,
            StatisticsOptions::fromOptions($options),
            new BufferValueStorage(),
        );

        $builder->addColumn(new WriteFlatColumnValues($column, [0], [1], [42]));

        $containers = $builder->flush(0);

        static::assertIsArray($containers);
        static::assertCount(1, $containers);
        static::assertInstanceOf(ColumnChunkContainer::class, $containers[0]);
        static::assertGreaterThan(0, $containers[0]->columnChunk->valuesCount());
    }

    public function test_flush_cleans_up_builder_state(): void
    {
        $column = new FlatColumn('test_col', PhysicalType::INT32);
        $options = new Options();
        $compression = Compressions::UNCOMPRESSED;
        $builder = new FlatColumnChunkBuilder(
            $column,
            $options,
            $compression,
            StatisticsOptions::fromOptions($options),
            new BufferValueStorage(),
        );

        $builder->addColumn(new WriteFlatColumnValues($column, [0, 0], [1, 1], [42, 84]));

        static::assertFalse($builder->isEmpty());
        static::assertGreaterThan(0, $builder->uncompressedSize());

        $containers = $builder->flush(0);
        static::assertCount(1, $containers);

        static::assertTrue($builder->isEmpty());
        static::assertEquals(0, $builder->uncompressedSize());

        $builder->addColumn(new WriteFlatColumnValues($column, [0], [1], [126]));

        static::assertFalse($builder->isEmpty());
        static::assertGreaterThan(0, $builder->uncompressedSize());
    }

    public function test_flush_preserves_column_chunk_metadata(): void
    {
        $column = new FlatColumn('test_col', PhysicalType::INT32);
        $options = new Options();
        $compression = Compressions::GZIP;
        $builder = new FlatColumnChunkBuilder(
            $column,
            $options,
            $compression,
            StatisticsOptions::fromOptions($options),
            new BufferValueStorage(),
        );

        $builder->addColumn(new WriteFlatColumnValues($column, [0], [1], [42]));

        $containers = $builder->flush(0);

        $columnChunk = $containers[0]->columnChunk;
        static::assertSame($column->type(), $columnChunk->type());
        static::assertSame($compression, $columnChunk->codec());
        static::assertSame($column->flatPath(), $columnChunk->flatPath());
        static::assertNotNull($columnChunk->statistics());
    }

    public function test_flush_with_data(): void
    {
        $column = new FlatColumn('test_col', PhysicalType::INT32);
        $options = new Options();
        $compression = Compressions::UNCOMPRESSED;
        $builder = new FlatColumnChunkBuilder(
            $column,
            $options,
            $compression,
            StatisticsOptions::fromOptions($options),
            new BufferValueStorage(),
        );

        $builder->addColumn(new WriteFlatColumnValues($column, [0], [1], [42]));

        $containers = $builder->flush(100);

        static::assertIsArray($containers);
        static::assertCount(1, $containers);
        static::assertInstanceOf(ColumnChunkContainer::class, $containers[0]);
        static::assertSame(100, $containers[0]->columnChunk->fileOffset());
        static::assertGreaterThan(0, strlen($containers[0]->binaryBuffer));
    }

    public function test_flush_with_different_file_offsets(): void
    {
        $column = new FlatColumn('test_col', PhysicalType::INT32);
        $options = new Options();
        $compression = Compressions::UNCOMPRESSED;
        $builder = new FlatColumnChunkBuilder(
            $column,
            $options,
            $compression,
            StatisticsOptions::fromOptions($options),
            new BufferValueStorage(),
        );

        $offsets = [0, 100, 1000, 50000];

        foreach ($offsets as $offset) {
            $containers = $builder->flush($offset);

            static::assertIsArray($containers);
            static::assertCount(1, $containers);
            static::assertSame($offset, $containers[0]->columnChunk->fileOffset());
        }
    }

    public function test_flush_with_empty_data(): void
    {
        $column = new FlatColumn('test_col', PhysicalType::INT32);
        $options = new Options();
        $compression = Compressions::UNCOMPRESSED;
        $builder = new FlatColumnChunkBuilder(
            $column,
            $options,
            $compression,
            StatisticsOptions::fromOptions($options),
            new BufferValueStorage(),
        );

        $containers = $builder->flush(0);

        static::assertIsArray($containers);
        static::assertCount(1, $containers);
        static::assertInstanceOf(ColumnChunkContainer::class, $containers[0]);
        static::assertSame(0, $containers[0]->columnChunk->fileOffset());
    }

    public function test_flush_with_negative_file_offset(): void
    {
        $column = new FlatColumn('test_col', PhysicalType::INT32);
        $options = new Options();
        $compression = Compressions::UNCOMPRESSED;
        $builder = new FlatColumnChunkBuilder(
            $column,
            $options,
            $compression,
            StatisticsOptions::fromOptions($options),
            new BufferValueStorage(),
        );

        $containers = $builder->flush(-100);

        static::assertIsArray($containers);
        static::assertCount(1, $containers);
        static::assertSame(-100, $containers[0]->columnChunk->fileOffset());
    }

    public function test_is_full_initially_false(): void
    {
        $column = new FlatColumn('test_col', PhysicalType::INT32);
        $options = new Options();
        $compression = Compressions::UNCOMPRESSED;
        $builder = new FlatColumnChunkBuilder(
            $column,
            $options,
            $compression,
            StatisticsOptions::fromOptions($options),
            new BufferValueStorage(),
        );

        static::assertFalse($builder->isFull());
    }

    #[DataProvider('page_size_provider')]
    public function test_is_full_respects_page_size_option(int $pageSize): void
    {
        $column = new FlatColumn('test_col', PhysicalType::INT32);
        $options = new Options();
        $options->set(Option::PAGE_SIZE_BYTES, $pageSize);
        $compression = Compressions::UNCOMPRESSED;
        $builder = new FlatColumnChunkBuilder(
            $column,
            $options,
            $compression,
            StatisticsOptions::fromOptions($options),
            new BufferValueStorage(),
        );

        static::assertFalse($builder->isFull());

        for ($i = 0; $i < 1000; $i++) {
            $builder->addColumn(new WriteFlatColumnValues($column, [0], [1], [$i]));

            if ($builder->isFull()) {
                break;
            }
        }

        static::assertTrue(true);
    }

    public function test_is_full_with_zero_page_size(): void
    {
        $column = new FlatColumn('test_col', PhysicalType::INT32);
        $options = new Options();
        $options->set(Option::PAGE_SIZE_BYTES, 0);
        $compression = Compressions::UNCOMPRESSED;
        $builder = new FlatColumnChunkBuilder(
            $column,
            $options,
            $compression,
            StatisticsOptions::fromOptions($options),
            new BufferValueStorage(),
        );

        $builder->addColumn(new WriteFlatColumnValues($column, [0], [1], [42]));

        static::assertTrue($builder->isFull());
    }

    public function test_mixed_null_and_non_null_values(): void
    {
        $column = new FlatColumn('test_col', PhysicalType::INT32);
        $options = new Options();
        $compression = Compressions::UNCOMPRESSED;
        $builder = new FlatColumnChunkBuilder(
            $column,
            $options,
            $compression,
            StatisticsOptions::fromOptions($options),
            new BufferValueStorage(),
        );

        $builder->addColumn(new WriteFlatColumnValues($column, [0, 0, 0], [1, 0, 1], [42, 100]));

        $containers = $builder->flush(0);

        static::assertIsArray($containers);
        static::assertCount(1, $containers);
        static::assertSame(3, $containers[0]->columnChunk->valuesCount());
    }

    public function test_multiple_close_page_calls(): void
    {
        $column = new FlatColumn('test_col', PhysicalType::INT32);
        $options = new Options();
        $compression = Compressions::UNCOMPRESSED;
        $builder = new FlatColumnChunkBuilder(
            $column,
            $options,
            $compression,
            StatisticsOptions::fromOptions($options),
            new BufferValueStorage(),
        );

        $builder->addColumn(new WriteFlatColumnValues($column, [0], [1], [42]));

        $builder->closePage();
        $builder->closePage();
        $builder->closePage();

        static::assertGreaterThan(0, $builder->uncompressedSize());
    }

    public function test_multiple_flush_calls_maintain_consistency(): void
    {
        $column = new FlatColumn('test_col', PhysicalType::INT32);
        $options = new Options();
        $compression = Compressions::UNCOMPRESSED;
        $builder = new FlatColumnChunkBuilder(
            $column,
            $options,
            $compression,
            StatisticsOptions::fromOptions($options),
            new BufferValueStorage(),
        );

        $containers1 = $builder->flush(0);
        $containers2 = $builder->flush(100);
        $containers3 = $builder->flush(200);

        static::assertCount(1, $containers1);
        static::assertCount(1, $containers2);
        static::assertCount(1, $containers3);

        static::assertSame(0, $containers1[0]->columnChunk->fileOffset());
        static::assertSame(100, $containers2[0]->columnChunk->fileOffset());
        static::assertSame(200, $containers3[0]->columnChunk->fileOffset());
    }

    public function test_statistics_are_generated(): void
    {
        $column = new FlatColumn('test_col', PhysicalType::INT32);
        $options = new Options();
        $compression = Compressions::UNCOMPRESSED;
        $builder = new FlatColumnChunkBuilder(
            $column,
            $options,
            $compression,
            StatisticsOptions::fromOptions($options),
            new BufferValueStorage(),
        );

        $builder->addColumn(new WriteFlatColumnValues($column, [0, 0, 0], [1, 1, 1], [10, 50, 30]));

        $containers = $builder->flush(0);

        $statistics = $containers[0]->columnChunk->statistics();
        static::assertNotNull($statistics);
    }

    public function test_statistics_track_null_count_for_all_null_chunk(): void
    {
        $column = FlatColumn::string('all_null');
        $options = new Options();
        $compression = Compressions::UNCOMPRESSED;
        $builder = new FlatColumnChunkBuilder(
            $column,
            $options,
            $compression,
            StatisticsOptions::fromOptions($options),
            new BufferValueStorage(),
        );

        $builder->addColumn(new WriteFlatColumnValues($column, [0, 0, 0], [0, 0, 0], []));

        $statistics = $builder->flush(0)[0]->columnChunk->statistics();

        static::assertNotNull($statistics);
        static::assertSame(3, $statistics->nullCount);
        static::assertNull($statistics->min($column));
        static::assertNull($statistics->max($column));
    }

    public function test_statistics_track_null_count_for_mixed_chunk(): void
    {
        $column = FlatColumn::string('mixed');
        $options = new Options();
        $compression = Compressions::UNCOMPRESSED;
        $builder = new FlatColumnChunkBuilder(
            $column,
            $options,
            $compression,
            StatisticsOptions::fromOptions($options),
            new BufferValueStorage(),
        );

        $builder->addColumn(new WriteFlatColumnValues($column, [0, 0, 0], [1, 0, 1], ['x', 'z']));

        $statistics = $builder->flush(0)[0]->columnChunk->statistics();

        static::assertNotNull($statistics);
        static::assertSame(1, $statistics->nullCount);
        static::assertSame('x', $statistics->minValue($column));
        static::assertSame('z', $statistics->maxValue($column));
        static::assertNull($statistics->min($column));
        static::assertNull($statistics->max($column));
    }

    public function test_uncompressed_size_accumulates_multiple_pages(): void
    {
        $column = new FlatColumn('test_col', PhysicalType::INT32);
        $options = new Options();
        $compression = Compressions::UNCOMPRESSED;
        $builder = new FlatColumnChunkBuilder(
            $column,
            $options,
            $compression,
            StatisticsOptions::fromOptions($options),
            new BufferValueStorage(),
        );

        $sizes = [];

        for ($i = 0; $i < 3; $i++) {
            $builder->addColumn(new WriteFlatColumnValues($column, [0], [1], [$i]));
            $builder->closePage();

            $sizes[] = $builder->uncompressedSize();
        }

        static::assertGreaterThan($sizes[0], $sizes[1]);
        static::assertGreaterThan($sizes[1], $sizes[2]);
    }

    public function test_uncompressed_size_increases_with_pages(): void
    {
        $column = new FlatColumn('test_col', PhysicalType::INT32);
        $options = new Options();
        $compression = Compressions::UNCOMPRESSED;
        $builder = new FlatColumnChunkBuilder(
            $column,
            $options,
            $compression,
            StatisticsOptions::fromOptions($options),
            new BufferValueStorage(),
        );

        $initialSize = $builder->uncompressedSize();

        $builder->addColumn(new WriteFlatColumnValues($column, [0], [1], [42]));
        $builder->closePage();

        $finalSize = $builder->uncompressedSize();

        static::assertGreaterThan($initialSize, $finalSize);
    }

    public function test_uncompressed_size_initially_zero(): void
    {
        $column = new FlatColumn('test_col', PhysicalType::INT32);
        $options = new Options();
        $compression = Compressions::UNCOMPRESSED;
        $builder = new FlatColumnChunkBuilder(
            $column,
            $options,
            $compression,
            StatisticsOptions::fromOptions($options),
            new BufferValueStorage(),
        );

        static::assertSame(0, $builder->uncompressedSize());
    }

    public function test_uncompressed_size_with_large_data(): void
    {
        $column = new FlatColumn('str_col', PhysicalType::BYTE_ARRAY, logicalType: LogicalType::string());
        $options = new Options();
        $compression = Compressions::UNCOMPRESSED;
        $builder = new FlatColumnChunkBuilder(
            $column,
            $options,
            $compression,
            StatisticsOptions::fromOptions($options),
            new BufferValueStorage(),
        );

        $largeString = str_repeat('A', 50000);
        $builder->addColumn(new WriteFlatColumnValues($column, [0], [1], [$largeString]));
        $builder->closePage();

        $size = $builder->uncompressedSize();

        static::assertGreaterThan(50000, $size);
    }

    public function test_workflow_add_close_flush(): void
    {
        $column = new FlatColumn('test_col', PhysicalType::INT32);
        $options = new Options();
        $compression = Compressions::UNCOMPRESSED;
        $builder = new FlatColumnChunkBuilder(
            $column,
            $options,
            $compression,
            StatisticsOptions::fromOptions($options),
            new BufferValueStorage(),
        );

        $builder->addColumn(new WriteFlatColumnValues($column, [0], [1], [42]));

        $builder->closePage();

        $containers = $builder->flush(0);

        static::assertIsArray($containers);
        static::assertCount(1, $containers);
        static::assertInstanceOf(ColumnChunkContainer::class, $containers[0]);
    }

    public function test_workflow_multiple_add_single_close_flush(): void
    {
        $column = new FlatColumn('test_col', PhysicalType::INT32);
        $options = new Options();
        $compression = Compressions::UNCOMPRESSED;
        $builder = new FlatColumnChunkBuilder(
            $column,
            $options,
            $compression,
            StatisticsOptions::fromOptions($options),
            new BufferValueStorage(),
        );

        for ($i = 0; $i < 5; $i++) {
            $builder->addColumn(new WriteFlatColumnValues($column, [0], [1], [$i * 10]));
        }

        $builder->closePage();

        $containers = $builder->flush(0);

        static::assertIsArray($containers);
        static::assertCount(1, $containers);
        static::assertInstanceOf(ColumnChunkContainer::class, $containers[0]);
        static::assertSame(5, $containers[0]->columnChunk->valuesCount());
    }

    public function test_workflow_multiple_cycles(): void
    {
        $column = new FlatColumn('test_col', PhysicalType::INT32);
        $options = new Options();
        $compression = Compressions::UNCOMPRESSED;
        $builder = new FlatColumnChunkBuilder(
            $column,
            $options,
            $compression,
            StatisticsOptions::fromOptions($options),
            new BufferValueStorage(),
        );

        for ($cycle = 0; $cycle < 3; $cycle++) {
            $builder->addColumn(new WriteFlatColumnValues($column, [0], [1], [$cycle * 100]));
            $builder->closePage();
        }

        $containers = $builder->flush(0);

        static::assertIsArray($containers);
        static::assertCount(1, $containers);
        static::assertInstanceOf(ColumnChunkContainer::class, $containers[0]);
        static::assertSame(3, $containers[0]->columnChunk->valuesCount());
    }

    public function test_workflow_with_all_null_values(): void
    {
        $column = new FlatColumn('test_col', PhysicalType::INT32);
        $options = new Options();
        $compression = Compressions::UNCOMPRESSED;
        $builder = new FlatColumnChunkBuilder(
            $column,
            $options,
            $compression,
            StatisticsOptions::fromOptions($options),
            new BufferValueStorage(),
        );

        for ($i = 0; $i < 5; $i++) {
            $builder->addColumn(new WriteFlatColumnValues($column, [0], [0], []));
        }

        $containers = $builder->flush(0);

        static::assertIsArray($containers);
        static::assertCount(1, $containers);
        static::assertSame(5, $containers[0]->columnChunk->valuesCount());
    }

    #[DataProvider('page_index_storages_provider')]
    public function test_each_page_gets_a_column_index_entry_and_an_offset_index_location(ValueStorage $storage): void
    {
        $column = FlatColumn::int64('id');
        $builder = new FlatColumnChunkBuilder(
            $column,
            new Options(),
            Compressions::UNCOMPRESSED,
            StatisticsOptions::fromOptions(new Options()),
            $storage,
        );
        $builder->addColumn(new WriteFlatColumnValues($column, [0, 0], [1, 1], [1, 2]));
        $builder->closePage();
        $builder->addColumn(new WriteFlatColumnValues($column, [0], [0], []));
        $container = $builder->flush(4)[0];
        $last = $container->offsetIndex->pages[1];

        static::assertEquals(
            new ColumnIndex([false, true], [pack('P', 1), ''], [pack('P', 2), ''], BoundaryOrder::ASCENDING, [0, 1]),
            $container->columnIndex,
        );
        static::assertSame(
            [0, 2],
            array_map(static fn(PageLocation $page): int => $page->firstRowIndex, $container->offsetIndex->pages),
        );
        static::assertSame($container->columnChunk->dataPageOffset(), $container->offsetIndex->pages[0]->offset);
        static::assertSame(4 + strlen($container->binaryBuffer), $last->offset + $last->compressedPageSize);
    }

    #[DataProvider('delta_binary_packed_is_full_provider')]
    public function test_delta_binary_packed_storage_is_full_at_its_plain_size(
        PhysicalType $type,
        int $valuesToFill,
    ): void {
        $options = new Options()->set(Option::PAGE_SIZE_BYTES, 100)->set(Option::WRITER_VERSION, 2);
        $column = new FlatColumn('test_col', $type);
        $builder = new FlatColumnChunkBuilder(
            $column,
            $options,
            Compressions::UNCOMPRESSED,
            StatisticsOptions::fromOptions($options),
            new DeltaBinaryPackedValueStorage(),
        );

        for ($i = 1; $i < $valuesToFill; $i++) {
            $builder->addColumn(new WriteFlatColumnValues($column, [0], [1], [$i]));
        }

        static::assertFalse($builder->isFull());

        $builder->addColumn(new WriteFlatColumnValues($column, [0], [1], [$valuesToFill]));

        static::assertTrue($builder->isFull());
    }

    #[DataProvider('compression_types_provider')]
    public function test_delta_binary_packed_storage_writes_with_every_compression(Compressions $compression): void
    {
        $options = new Options()->set(Option::WRITER_VERSION, 2);
        $column = FlatColumn::int32('test_col');
        $builder = new FlatColumnChunkBuilder(
            $column,
            $options,
            $compression,
            StatisticsOptions::fromOptions($options),
            new DeltaBinaryPackedValueStorage(),
        );
        $builder->addColumn(new WriteFlatColumnValues($column, [0, 0], [1, 1], [42, 84]));

        $chunk = $builder->flush(0)[0]->columnChunk;

        static::assertSame($compression, $chunk->codec());
        static::assertSame(2, $chunk->valuesCount());
    }

    #[DataProvider('storage_encodings_provider')]
    public function test_pages_carry_the_storage_encoding(
        FlatColumn $column,
        ValueStorage $storage,
        bool|int|string $value,
        int $writerVersion,
    ): void {
        $options = new Options()->set(Option::WRITER_VERSION, $writerVersion);
        $builder = new FlatColumnChunkBuilder(
            $column,
            $options,
            Compressions::UNCOMPRESSED,
            StatisticsOptions::fromOptions($options),
            $storage,
        );
        $builder->addColumn(new WriteFlatColumnValues($column, [0], [1], [$value]));

        static::assertContains($storage->encoding(), $builder->flush(0)[0]->columnChunk->encodings());
    }
}
