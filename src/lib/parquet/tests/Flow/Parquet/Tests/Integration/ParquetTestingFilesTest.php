<?php

declare(strict_types=1);

namespace Flow\Parquet\Tests\Integration;

use Closure;
use DateTimeImmutable;
use Flow\Parquet\Engine\RustParquetEngine;
use Flow\Parquet\Exception\InvalidArgumentException;
use Flow\Parquet\Exception\RuntimeException;
use Flow\Parquet\Reader;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\Attributes\Group;
use PHPUnit\Framework\TestCase;

use function array_column;
use function array_fill;
use function array_map;
use function array_slice;
use function extension_loaded;
use function iterator_to_array;
use function var_export;

final class ParquetTestingFilesTest extends TestCase
{
    /**
     * @return iterable<string, array{Closure(): Reader}>
     */
    public static function engines(): iterable
    {
        yield 'php' => [static fn(): Reader => Reader::php()];
        yield 'rust' => [static fn(): Reader => new Reader(engine: new RustParquetEngine())];
    }

    protected function setUp(): void
    {
        if ($this->dataName() === 'rust' && !extension_loaded('arrow')) {
            self::markTestSkipped('arrow is not loaded');
        }
    }

    /**
     * @param Closure(): Reader $reader
     */
    #[DataProvider('engines')]
    public function test_concatenated_gzip_members_reads_every_member(Closure $reader): void
    {
        $rows = iterator_to_array(
            $reader()->read(__DIR__ . '/Fixtures/parquet-testing/concatenated_gzip_members.parquet')->values(),
            false,
        );

        static::assertCount(513, $rows);
        static::assertSame('513', $rows[512]['long_col']);
    }

    /**
     * @param Closure(): Reader $reader
     */
    #[DataProvider('engines')]
    public function test_float16_decodes_to_float(Closure $reader): void
    {
        static::assertSame(
            ['NULL', '1.0', '-2.0', 'NAN', '0.0', '-1.0', '-0.0', '2.0'],
            array_map(
                static fn(mixed $value): string => var_export($value, true),
                array_column(
                    iterator_to_array(
                        $reader()
                            ->read(__DIR__ . '/Fixtures/parquet-testing/float16_nonzeros_and_nans.parquet')
                            ->values(),
                        false,
                    ),
                    'x',
                ),
            ),
        );
        static::assertSame(
            ['NULL', '0.0', 'NAN'],
            array_map(
                static fn(mixed $value): string => var_export($value, true),
                array_column(
                    iterator_to_array(
                        $reader()->read(__DIR__ . '/Fixtures/parquet-testing/float16_zeros_and_nans.parquet')->values(),
                        false,
                    ),
                    'x',
                ),
            ),
        );
    }

    /**
     * @param Closure(): Reader $reader
     */
    #[DataProvider('engines')]
    public function test_legacy_two_level_list(Closure $reader): void
    {
        static::assertSame(
            [['a' => [[1, 2], [3, 4]]]],
            iterator_to_array(
                $reader()->read(__DIR__ . '/Fixtures/parquet-testing/old_list_structure.parquet')->values(),
                false,
            ),
        );
    }

    /**
     * @param Closure(): Reader $reader
     */
    #[DataProvider('engines')]
    public function test_null_struct_inside_map_value(Closure $reader): void
    {
        static::assertSame(
            [
                'id' => 2,
                'int_array' => [null, 1, 2, null, 3, null],
                'int_array_Array' => [[null, 1, 2, null], [3, null, 4], [], null],
                'int_map' => ['k1' => 2, 'k2' => null],
                'int_Map_Array' => [['k3' => null, 'k1' => 1], null, []],
                'nested_struct' => [
                    'A' => null,
                    'b' => [null],
                    'C' => [
                        'd' => [
                            [
                                ['E' => null, 'F' => null],
                                ['E' => 10, 'F' => 'aaa'],
                                ['E' => null, 'F' => null],
                                ['E' => -10, 'F' => 'bbb'],
                                ['E' => null, 'F' => null],
                            ],
                            [['E' => 11, 'F' => 'c'], null],
                            [],
                            null,
                        ],
                    ],
                    'g' => [
                        'g1' => ['H' => ['i' => [2.2, null]]],
                        'g2' => ['H' => ['i' => []]],
                        'g3' => null,
                        'g4' => ['H' => ['i' => null]],
                        'g5' => ['H' => null],
                    ],
                ],
            ],
            iterator_to_array(
                $reader()->read(__DIR__ . '/Fixtures/parquet-testing/nullable.impala.parquet')->values(),
                false,
            )[1],
        );
    }

    /**
     * @param Closure(): Reader $reader
     */
    #[DataProvider('engines')]
    public function test_repeated_field_without_annotation_is_a_list(Closure $reader): void
    {
        static::assertSame(
            [
                ['id' => 1, 'phoneNumbers' => null],
                ['id' => 2, 'phoneNumbers' => null],
                ['id' => 3, 'phoneNumbers' => ['phone' => []]],
                ['id' => 4, 'phoneNumbers' => ['phone' => [['number' => 5555555555, 'kind' => null]]]],
                ['id' => 5, 'phoneNumbers' => ['phone' => [['number' => 1111111111, 'kind' => 'home']]]],
                [
                    'id' => 6,
                    'phoneNumbers' => [
                        'phone' => [
                            ['number' => 1111111111, 'kind' => 'home'],
                            ['number' => 2222222222, 'kind' => null],
                            ['number' => 3333333333, 'kind' => 'mobile'],
                        ],
                    ],
                ],
            ],
            iterator_to_array(
                $reader()->read(__DIR__ . '/Fixtures/parquet-testing/repeated_no_annotation.parquet')->values(),
                false,
            ),
        );
    }

    /**
     * @param Closure(): Reader $reader
     */
    #[DataProvider('engines')]
    public function test_repeated_primitive_without_list(Closure $reader): void
    {
        static::assertSame(
            [
                [
                    'Int32_list' => [0, 1, 2, 3],
                    'String_list' => ['foo', 'zero', 'one', 'two'],
                    'group_of_lists' => [
                        'Int32_list_in_group' => [0, 1, 2, 3],
                        'String_list_in_group' => ['foo', 'zero', 'one', 'two'],
                    ],
                ],
                [
                    'Int32_list' => [],
                    'String_list' => ['three'],
                    'group_of_lists' => ['Int32_list_in_group' => [], 'String_list_in_group' => ['three']],
                ],
                [
                    'Int32_list' => [4],
                    'String_list' => ['four'],
                    'group_of_lists' => ['Int32_list_in_group' => [4], 'String_list_in_group' => ['four']],
                ],
                [
                    'Int32_list' => [5, 6, 7, 8],
                    'String_list' => ['five', 'six', 'seven', 'eight'],
                    'group_of_lists' => [
                        'Int32_list_in_group' => [5, 6, 7, 8],
                        'String_list_in_group' => ['five', 'six', 'seven', 'eight'],
                    ],
                ],
            ],
            iterator_to_array(
                $reader()->read(__DIR__ . '/Fixtures/parquet-testing/repeated_primitive_no_list.parquet')->values(),
                false,
            ),
        );
    }

    /**
     * @param Closure(): Reader $reader
     */
    #[DataProvider('engines')]
    public function test_rle_boolean_data_page_v2_reads_levels_by_byte_length(Closure $reader): void
    {
        $values = array_column(
            iterator_to_array(
                $reader()->read(__DIR__ . '/Fixtures/parquet-testing/rle_boolean_encoding.parquet')->values(),
                false,
            ),
            'datatype_boolean',
        );

        static::assertCount(68, $values);
        static::assertSame([true, false, null, true, true, false, false, true], array_slice($values, 0, 8));
    }

    /**
     * @param Closure(): Reader $reader
     */
    #[DataProvider('engines')]
    public function test_rows_number_is_the_row_group_sum(Closure $reader): void
    {
        $file = $reader()->read(__DIR__ . '/Fixtures/parquet-testing/repeated_no_annotation.parquet');

        static::assertSame(6, $file->metadata()->rowsNumber());
        static::assertCount(6, iterator_to_array($file->values(), false));
    }

    /**
     * @param Closure(): Reader $reader
     */
    #[DataProvider('engines')]
    #[Group('zstd-extension')]
    public function test_byte_stream_split_float_and_double(Closure $reader): void
    {
        if ($this->dataName() === 'php' && !extension_loaded('zstd')) {
            static::markTestSkipped('The Zstd extension is not available');
        }

        // Expected values: DuckDB and the Rust engine agree.
        $rows = iterator_to_array(
            $reader()->read(__DIR__ . '/Fixtures/parquet-testing/byte_stream_split.zstd.parquet')->values(),
            false,
        );

        static::assertCount(300, $rows);
        static::assertSame(['f32' => 1.764052391052246, 'f64' => -1.3065268517353166], $rows[0]);
        static::assertSame(['f32' => 0.3700558841228485, 'f64' => -0.17858909208732915], $rows[299]);
    }

    /**
     * @param Closure(): Reader $reader
     */
    #[DataProvider('engines')]
    public function test_byte_stream_split_extended(Closure $reader): void
    {
        // Expected values: every BYTE_STREAM_SPLIT column equals its PLAIN twin, as arrow-rs parquet_testing.rs:418 asserts.
        foreach (iterator_to_array(
            $reader()->read(__DIR__ . '/Fixtures/parquet-testing/byte_stream_split_extended.gzip.parquet')->values(),
            false,
        ) as $row) {
            foreach (['float16', 'float', 'double', 'int32', 'int64', 'flba5', 'decimal'] as $type) {
                static::assertSame(
                    var_export($row[$type . '_plain'], true),
                    var_export($row[$type . '_byte_stream_split'], true),
                );
            }
        }
    }

    /**
     * @param Closure(): Reader $reader
     */
    #[DataProvider('engines')]
    #[Group('zstd-extension')]
    public function test_alp_extended(Closure $reader): void
    {
        if ($this->dataName() === 'php' && !extension_loaded('zstd')) {
            static::markTestSkipped('The Zstd extension is not available');
        }

        // Expected values: every ALP column equals its PLAIN twin, as arrow-rs test_alp_extended asserts.
        $rows = iterator_to_array(
            $reader()->read(__DIR__ . '/Fixtures/parquet-testing/alp_extended.zstd.parquet')->values(),
            false,
        );

        static::assertCount(9032, $rows);

        foreach ($rows as $row) {
            foreach (['32', '1024', '4096'] as $vectorSize) {
                static::assertSame(
                    var_export($row['float_plain'], true),
                    var_export($row['float_alp_' . $vectorSize], true),
                );
                static::assertSame(
                    var_export($row['double_plain'], true),
                    var_export($row['double_alp_' . $vectorSize], true),
                );
            }
        }
    }

    /**
     * @param Closure(): Reader $reader
     */
    #[DataProvider('engines')]
    #[Group('lz4-extension')]
    public function test_hadoop_lz4(Closure $reader): void
    {
        if ($this->dataName() === 'php' && !extension_loaded('lz4')) {
            static::markTestSkipped('The lz4 extension is not available');
        }

        // Expected values: DuckDB and the Rust engine agree.
        static::assertSame(
            [
                ['c0' => 1593604800, 'c1' => 'abc', 'v11' => 42.0],
                ['c0' => 1593604800, 'c1' => 'def', 'v11' => 7.7],
                ['c0' => 1593604801, 'c1' => 'abc', 'v11' => 42.125],
                ['c0' => 1593604801, 'c1' => 'def', 'v11' => 7.7],
            ],
            iterator_to_array(
                $reader()->read(__DIR__ . '/Fixtures/parquet-testing/hadoop_lz4_compressed.parquet')->values(),
                false,
            ),
        );
    }

    /**
     * @param Closure(): Reader $reader
     */
    #[DataProvider('engines')]
    #[Group('lz4-extension')]
    public function test_hadoop_lz4_larger(Closure $reader): void
    {
        if ($this->dataName() === 'php' && !extension_loaded('lz4')) {
            static::markTestSkipped('The lz4 extension is not available');
        }

        // Expected values: DuckDB and the Rust engine agree.
        $rows = iterator_to_array(
            $reader()->read(__DIR__ . '/Fixtures/parquet-testing/hadoop_lz4_compressed_larger.parquet')->values(),
            false,
        );

        static::assertCount(10000, $rows);
        static::assertSame(['a' => 'c7ce6bef-d5b0-4863-b199-8ea8c7fb117b'], $rows[0]);
        static::assertSame(['a' => '85440778-460a-41ac-aa2e-ac3ee41696bf'], $rows[9999]);
    }

    /**
     * @param Closure(): Reader $reader
     */
    #[DataProvider('engines')]
    #[Group('lz4-extension')]
    public function test_non_hadoop_lz4(Closure $reader): void
    {
        if ($this->dataName() === 'php' && !extension_loaded('lz4')) {
            static::markTestSkipped('The lz4 extension is not available');
        }

        // Expected values: DuckDB and the Rust engine agree.
        static::assertSame(
            [
                ['c0' => 1593604800, 'c1' => 'abc', 'v11' => 42.0],
                ['c0' => 1593604800, 'c1' => 'def', 'v11' => 7.7],
                ['c0' => 1593604801, 'c1' => 'abc', 'v11' => 42.125],
                ['c0' => 1593604801, 'c1' => 'def', 'v11' => 7.7],
            ],
            iterator_to_array(
                $reader()->read(__DIR__ . '/Fixtures/parquet-testing/non_hadoop_lz4_compressed.parquet')->values(),
                false,
            ),
        );
    }

    /**
     * @param Closure(): Reader $reader
     */
    #[DataProvider('engines')]
    public function test_int96_from_spark(Closure $reader): void
    {
        // Expected values: arrow-rs to_micros(), which the Rust engine returns.
        static::assertSame(
            [
                '2024-01-01 20:34:56.123456',
                '2024-01-01 01:00:00.000000',
                '9999-12-31 03:00:00.000000',
                '2024-12-30 23:00:00.000000',
                null,
                '290000-12-30 23:00:00.000000',
            ],
            array_map(
                static fn(?DateTimeImmutable $value): ?string => $value?->format('Y-m-d H:i:s.u'),
                array_column(
                    iterator_to_array(
                        $reader()->read(__DIR__ . '/Fixtures/parquet-testing/int96_from_spark.parquet')->values(),
                        false,
                    ),
                    'a',
                ),
            ),
        );
    }

    /**
     * @param Closure(): Reader $reader
     */
    #[DataProvider('engines')]
    public function test_nan_in_stats(Closure $reader): void
    {
        // Expected values: DuckDB and the Rust engine agree.
        static::assertSame(
            ['1.0', 'NAN'],
            array_map(
                static fn(mixed $value): string => var_export($value, true),
                array_column(
                    iterator_to_array(
                        $reader()->read(__DIR__ . '/Fixtures/parquet-testing/nan_in_stats.parquet')->values(),
                        false,
                    ),
                    'x',
                ),
            ),
        );
    }

    public function test_dict_page_offset_zero(): void
    {
        // Expected values: DuckDB; arrow-rs, and so the Rust engine, fail in the footer decode.
        static::assertSame(array_fill(0, 39, [
            'l_partkey' => 1552,
        ]), iterator_to_array(Reader::php()->read(__DIR__ . '/Fixtures/parquet-testing/dict-page-offset-zero.parquet')->values(), false));
    }

    /**
     * @param Closure(): Reader $reader
     */
    #[DataProvider('engines')]
    public function test_map_without_value_column_is_a_list_of_keys(Closure $reader): void
    {
        // Expected values: arrow-rs parquet_testing.rs:187 and the Rust engine.
        foreach (iterator_to_array(
            $reader()->read(__DIR__ . '/Fixtures/parquet-testing/map_no_value.parquet')->values(),
            false,
        ) as $row) {
            static::assertSame($row['my_list'], $row['my_map_no_v']);
        }
    }

    /**
     * @param Closure(): Reader $reader
     */
    #[DataProvider('engines')]
    public function test_timestamp_on_fixed_len_byte_array_throws(Closure $reader): void
    {
        // Expected behavior: arrow-rs and the Rust engine refuse the file.
        $this->expectException(
            $this->dataName() === 'rust' ? RuntimeException::class : InvalidArgumentException::class,
        );
        $this->expectExceptionMessageMatches('/(?=.*timestamp_millis)(?=.*annotate .+ from FIXED_LEN_BYTE_ARRAY)/is');

        iterator_to_array(
            $reader()->read(__DIR__ . '/Fixtures/parquet-testing/flba12_timestamp.parquet')->values(),
            false,
        );
    }
}
