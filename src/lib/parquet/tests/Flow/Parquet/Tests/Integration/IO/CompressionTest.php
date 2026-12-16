<?php

declare(strict_types=1);

namespace Flow\Parquet\Tests\Integration\IO;

use Faker\Factory;
use Flow\Parquet\Consts;
use Flow\Parquet\Engine\PhpParquetEngine;
use Flow\Parquet\Engine\RustParquetEngine;
use Flow\Parquet\Option;
use Flow\Parquet\Options;
use Flow\Parquet\ParquetFile\Compressions;
use Flow\Parquet\ParquetFile\Schema;
use Flow\Parquet\ParquetFile\Schema\FlatColumn;
use Flow\Parquet\ParquetFile\Schema\ListElement;
use Flow\Parquet\ParquetFile\Schema\NestedColumn;
use Flow\Parquet\Reader;
use Flow\Parquet\Tests\Context\TestParquetFile;
use Flow\Parquet\Tests\Mother\ParquetEngineMother;
use Flow\Parquet\Writer;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\Attributes\Group;

use function array_map;
use function array_merge;
use function extension_loaded;
use function Flow\ETL\DSL\generate_random_int;
use function iterator_to_array;
use function range;

class CompressionTest extends ParquetIntegrationTestCase
{
    #[Group('brotli-extension')]
    #[DataProvider('engine_provider')]
    public function test_writing_and_reading_file_with_brotli_compression(string $engineClass): void
    {
        $engine = ParquetEngineMother::create($engineClass);
        if (!extension_loaded('brotli')) {
            static::markTestSkipped('The Brotli extension is not available');
        }

        $path = TestParquetFile::path($this);

        $writer = new Writer(compression: Compressions::BROTLI, engine: $engine);

        $schema = Schema::with(NestedColumn::struct('struct', [
            FlatColumn::int64('int64'),
            FlatColumn::boolean('boolean'),
            FlatColumn::string('string'),
            FlatColumn::int32('int32'),
            NestedColumn::list('list_of_int', ListElement::int32()),
            NestedColumn::list('list_of_string', ListElement::string()),
        ]));

        $faker = Factory::create();
        $inputData = array_merge(...array_map(
            static fn(int $i): array => [
                [
                    'struct' => [
                        'int64' => $faker->numberBetween(0, Consts::PHP_INT64_MAX),
                        'boolean' => $faker->boolean(),
                        'string' => $faker->text(150),
                        'int32' => $faker->numberBetween(0, Consts::PHP_INT32_MAX),
                        'list_of_int' => array_map(
                            static fn($i) => $faker->numberBetween(0, Consts::PHP_INT32_MAX),
                            range(1, generate_random_int(2, 10)),
                        ),
                        'list_of_string' => array_map(
                            static fn($i) => $faker->text(10),
                            range(1, generate_random_int(2, 10)),
                        ),
                    ],
                ],
            ],
            range(1, 100),
        ));

        $writer->write($path, $schema, $inputData);

        static::assertSame(
            $inputData,
            iterator_to_array(
                new Reader(engine: $engine)
                    ->read($path)
                    ->values(),
            ),
        );
        static::assertFileExists($path);
    }

    #[DataProvider('engine_provider')]
    public function test_writing_and_reading_file_with_gzip_compression(string $engineClass): void
    {
        $engine = ParquetEngineMother::create($engineClass);
        $path = TestParquetFile::path($this);

        $writer = new Writer(compression: Compressions::GZIP, engine: $engine);

        $schema = Schema::with(NestedColumn::struct('struct', [
            FlatColumn::int64('int64'),
            FlatColumn::boolean('boolean'),
            FlatColumn::string('string'),
            FlatColumn::int32('int32'),
            NestedColumn::list('list_of_int', ListElement::int32()),
            NestedColumn::list('list_of_string', ListElement::string()),
        ]));

        $faker = Factory::create();
        $inputData = array_merge(...array_map(
            static fn(int $i): array => [
                [
                    'struct' => [
                        'int64' => $faker->numberBetween(0, Consts::PHP_INT64_MAX),
                        'boolean' => $faker->boolean(),
                        'string' => $faker->text(150),
                        'int32' => $faker->numberBetween(0, Consts::PHP_INT32_MAX),
                        'list_of_int' => array_map(
                            static fn($i) => $faker->numberBetween(0, Consts::PHP_INT32_MAX),
                            range(1, generate_random_int(2, 10)),
                        ),
                        'list_of_string' => array_map(
                            static fn($i) => $faker->text(10),
                            range(1, generate_random_int(2, 10)),
                        ),
                    ],
                ],
            ],
            range(1, 100),
        ));

        $writer->write($path, $schema, $inputData);

        static::assertSame(
            $inputData,
            iterator_to_array(
                new Reader(engine: $engine)
                    ->read($path)
                    ->values(),
            ),
        );
        static::assertFileExists($path);
    }

    #[Group('lz4-extension')]
    #[DataProvider('engine_provider')]
    public function test_writing_and_reading_file_with_lz4_compression(string $engineClass): void
    {
        $engine = ParquetEngineMother::create($engineClass);
        if (!extension_loaded('lz4')) {
            static::markTestSkipped('The lz4 extension is not available');
        }

        $path = TestParquetFile::path($this);

        $writer = new Writer(compression: Compressions::LZ4, engine: $engine);

        $schema = Schema::with(NestedColumn::struct('struct', [
            FlatColumn::int64('int64'),
            FlatColumn::boolean('boolean'),
            FlatColumn::string('string'),
            FlatColumn::int32('int32'),
            NestedColumn::list('list_of_int', ListElement::int32()),
            NestedColumn::list('list_of_string', ListElement::string()),
        ]));

        $faker = Factory::create();
        $inputData = array_merge(...array_map(
            static fn(int $i): array => [
                [
                    'struct' => [
                        'int64' => $faker->numberBetween(0, Consts::PHP_INT64_MAX),
                        'boolean' => $faker->boolean(),
                        'string' => $faker->text(150),
                        'int32' => $faker->numberBetween(0, Consts::PHP_INT32_MAX),
                        'list_of_int' => array_map(
                            static fn($i) => $faker->numberBetween(0, Consts::PHP_INT32_MAX),
                            range(1, generate_random_int(2, 10)),
                        ),
                        'list_of_string' => array_map(
                            static fn($i) => $faker->text(10),
                            range(1, generate_random_int(2, 10)),
                        ),
                    ],
                ],
            ],
            range(1, 100),
        ));

        $writer->write($path, $schema, $inputData);

        static::assertSame(
            $inputData,
            iterator_to_array(
                new Reader(engine: $engine)
                    ->read($path)
                    ->values(),
            ),
        );
        static::assertFileExists($path);
    }

    #[Group('lz4-extension')]
    #[DataProvider('engine_provider')]
    public function test_writing_and_reading_file_with_lz4_raw_compression(string $engineClass): void
    {
        $engine = ParquetEngineMother::create($engineClass);
        if (!extension_loaded('lz4')) {
            static::markTestSkipped('The lz4 extension is not available');
        }

        $path = TestParquetFile::path($this);

        $writer = new Writer(compression: Compressions::LZ4_RAW, engine: $engine);

        $schema = Schema::with(NestedColumn::struct('struct', [
            FlatColumn::int64('int64'),
            FlatColumn::boolean('boolean'),
            FlatColumn::string('string'),
            FlatColumn::int32('int32'),
            NestedColumn::list('list_of_int', ListElement::int32()),
            NestedColumn::list('list_of_string', ListElement::string()),
        ]));

        $faker = Factory::create();
        $inputData = array_merge(...array_map(
            static fn(int $i): array => [
                [
                    'struct' => [
                        'int64' => $faker->numberBetween(0, Consts::PHP_INT64_MAX),
                        'boolean' => $faker->boolean(),
                        'string' => $faker->text(150),
                        'int32' => $faker->numberBetween(0, Consts::PHP_INT32_MAX),
                        'list_of_int' => array_map(
                            static fn($i) => $faker->numberBetween(0, Consts::PHP_INT32_MAX),
                            range(1, generate_random_int(2, 10)),
                        ),
                        'list_of_string' => array_map(
                            static fn($i) => $faker->text(10),
                            range(1, generate_random_int(2, 10)),
                        ),
                    ],
                ],
            ],
            range(1, 100),
        ));

        $writer->write($path, $schema, $inputData);

        static::assertSame(
            $inputData,
            iterator_to_array(
                new Reader(engine: $engine)
                    ->read($path)
                    ->values(),
            ),
        );
        static::assertFileExists($path);
    }

    #[Group('lz4-extension')]
    #[DataProvider('engine_provider')]
    public function test_writing_and_reading_all_null_column_with_lz4_compression(string $engineClass): void
    {
        if (!extension_loaded('lz4')) {
            static::markTestSkipped('The lz4 extension is not available');
        }

        $engine = ParquetEngineMother::create($engineClass);
        $path = TestParquetFile::path($this);
        $rows = array_map(static fn(int $id): array => ['id' => $id, 'all_null_string' => null], range(1, 288));

        new Writer(compression: Compressions::LZ4, engine: $engine)->write(
            $path,
            Schema::with(FlatColumn::int64('id'), FlatColumn::string('all_null_string')),
            $rows,
        );

        static::assertSame(
            $rows,
            iterator_to_array(
                new Reader(engine: $engine)
                    ->read($path)
                    ->values(),
            ),
        );
    }

    #[Group('lz4-extension')]
    public function test_lz4_written_by_the_php_engine_is_read_by_the_rust_engine(): void
    {
        if (!extension_loaded('lz4') || !extension_loaded('arrow')) {
            static::markTestSkipped('The lz4 and arrow extensions are not available');
        }

        $path = TestParquetFile::path($this);
        $rows = array_map(static fn(int $id): array => ['id' => $id, 'name' => "name {$id}"], range(1, 288));

        new Writer(compression: Compressions::LZ4, engine: new PhpParquetEngine())->write(
            $path,
            Schema::with(FlatColumn::int64('id'), FlatColumn::string('name')),
            $rows,
        );

        static::assertSame(
            $rows,
            iterator_to_array(
                new Reader(engine: new RustParquetEngine())
                    ->read($path)
                    ->values(),
            ),
        );
    }

    #[Group('lz4-extension')]
    #[DataProvider('engine_provider')]
    public function test_writing_and_reading_all_null_column_with_lz4_raw_compression(string $engineClass): void
    {
        if (!extension_loaded('lz4')) {
            static::markTestSkipped('The lz4 extension is not available');
        }

        $engine = ParquetEngineMother::create($engineClass);
        $path = TestParquetFile::path($this);
        $rows = array_map(static fn(int $id): array => ['id' => $id, 'all_null_string' => null], range(1, 288));

        new Writer(compression: Compressions::LZ4_RAW, engine: $engine)->write(
            $path,
            Schema::with(FlatColumn::int64('id'), FlatColumn::string('all_null_string')),
            $rows,
        );

        static::assertSame(
            $rows,
            iterator_to_array(
                new Reader(engine: $engine)
                    ->read($path)
                    ->values(),
            ),
        );
    }

    #[Group('snappy-extension')]
    #[DataProvider('engine_provider')]
    public function test_writing_and_reading_file_with_snappy_compression(string $engineClass): void
    {
        $engine = ParquetEngineMother::create($engineClass);
        if (!extension_loaded('snappy')) {
            static::markTestSkipped('The snappy extension is not available');
        }

        $path = TestParquetFile::path($this);

        $writer = new Writer(compression: Compressions::SNAPPY, engine: $engine);

        $schema = Schema::with(NestedColumn::struct('struct', [
            FlatColumn::int64('int64'),
            FlatColumn::boolean('boolean'),
            FlatColumn::string('string'),
            FlatColumn::int32('int32'),
            NestedColumn::list('list_of_int', ListElement::int32()),
            NestedColumn::list('list_of_string', ListElement::string()),
        ]));

        $faker = Factory::create();
        $inputData = array_merge(...array_map(
            static fn(int $i): array => [
                [
                    'struct' => [
                        'int64' => $faker->numberBetween(0, Consts::PHP_INT64_MAX),
                        'boolean' => $faker->boolean(),
                        'string' => $faker->text(150),
                        'int32' => $faker->numberBetween(0, Consts::PHP_INT32_MAX),
                        'list_of_int' => array_map(
                            static fn($i) => $faker->numberBetween(0, Consts::PHP_INT32_MAX),
                            range(1, generate_random_int(2, 10)),
                        ),
                        'list_of_string' => array_map(
                            static fn($i) => $faker->text(10),
                            range(1, generate_random_int(2, 10)),
                        ),
                    ],
                ],
            ],
            range(1, 100),
        ));

        $writer->write($path, $schema, $inputData);

        static::assertSame(
            $inputData,
            iterator_to_array(
                new Reader(engine: $engine)
                    ->read($path)
                    ->values(),
            ),
        );
        static::assertFileExists($path);
    }

    #[DataProvider('engine_provider')]
    public function test_writing_all_null_column_with_snappy_compression_writes_no_empty_page(string $engineClass): void
    {
        $engine = ParquetEngineMother::create($engineClass);
        $path = TestParquetFile::path($this);

        new Writer(compression: Compressions::SNAPPY, engine: $engine)->write(
            $path,
            Schema::with(FlatColumn::int64('id'), FlatColumn::string('all_null_string')),
            array_map(static fn(int $id): array => ['id' => $id, 'all_null_string' => null], range(1, 288)),
        );

        foreach (new Reader(engine: $engine)
            ->read($path)
            ->pageHeaders() as $header) {
            static::assertGreaterThan(
                0,
                $header->pageHeader->compressedPageSize(),
                $header->column->name() . ' ' . $header->pageHeader->type()->name . ' page is empty',
            );
        }
    }

    #[DataProvider('engine_provider')]
    public function test_writing_all_null_plain_column_with_snappy_compression_writes_no_empty_values_section(
        string $engineClass,
    ): void {
        $path = TestParquetFile::path($this);

        new Writer(
            compression: Compressions::SNAPPY,
            options: Options::default()->set(Option::WRITER_VERSION, 2)->set(Option::DICTIONARY_ENABLED, false),
            engine: ParquetEngineMother::create($engineClass),
        )->write(
            $path,
            Schema::with(FlatColumn::double('all_null_double')),
            array_map(static fn(): array => ['all_null_double' => null], range(1, 288)),
        );

        foreach (new Reader(engine: ParquetEngineMother::create($engineClass))
            ->read($path)
            ->pageHeaders() as $header) {
            $dataPageHeaderV2 = $header->pageHeader->dataPageHeaderV2();

            static::assertNotNull($dataPageHeaderV2);
            static::assertGreaterThan(
                0,
                $header->pageHeader->compressedPageSize() - $dataPageHeaderV2->definitionsByteLength()
                - $dataPageHeaderV2->repetitionsByteLength(),
                'all_null_double DATA_PAGE_V2 values section is empty',
            );
        }
    }

    #[DataProvider('engine_provider')]
    public function test_writing_and_reading_file_with_snappy_polyfill(string $engineClass): void
    {
        $engine = ParquetEngineMother::create($engineClass);
        if (extension_loaded('snappy')) {
            static::markTestSkipped('The snappy extension is available');
        }

        $path = TestParquetFile::path($this);

        $writer = new Writer(compression: Compressions::SNAPPY, engine: $engine);

        $schema = Schema::with(NestedColumn::struct('struct', [
            FlatColumn::int64('int64'),
            FlatColumn::boolean('boolean'),
            FlatColumn::string('string'),
            FlatColumn::int32('int32'),
            NestedColumn::list('list_of_int', ListElement::int32()),
            NestedColumn::list('list_of_string', ListElement::string()),
        ]));

        $faker = Factory::create();
        $inputData = array_merge(...array_map(
            static fn(int $i): array => [
                [
                    'struct' => [
                        'int64' => $faker->numberBetween(0, Consts::PHP_INT64_MAX),
                        'boolean' => $faker->boolean(),
                        'string' => $faker->text(150),
                        'int32' => $faker->numberBetween(0, Consts::PHP_INT32_MAX),
                        'list_of_int' => array_map(
                            static fn($i) => $faker->numberBetween(0, Consts::PHP_INT32_MAX),
                            range(1, generate_random_int(2, 10)),
                        ),
                        'list_of_string' => array_map(
                            static fn($i) => $faker->text(10),
                            range(1, generate_random_int(2, 10)),
                        ),
                    ],
                ],
            ],
            range(1, 100),
        ));

        $writer->write($path, $schema, $inputData);

        static::assertSame(
            $inputData,
            iterator_to_array(
                new Reader(engine: $engine)
                    ->read($path)
                    ->values(),
            ),
        );
        static::assertFileExists($path);
    }

    #[DataProvider('engine_provider')]
    public function test_writing_and_reading_file_with_uncompressed_compression(string $engineClass): void
    {
        $engine = ParquetEngineMother::create($engineClass);
        $path = TestParquetFile::path($this);

        $writer = new Writer(compression: Compressions::UNCOMPRESSED, engine: $engine);

        $schema = Schema::with(NestedColumn::struct('struct', [
            FlatColumn::int64('int64'),
            FlatColumn::boolean('boolean'),
            FlatColumn::string('string'),
            FlatColumn::int32('int32'),
            NestedColumn::list('list_of_int', ListElement::int32()),
            NestedColumn::list('list_of_string', ListElement::string()),
        ]));

        $faker = Factory::create();
        $inputData = array_merge(...array_map(
            static fn(int $i): array => [
                [
                    'struct' => [
                        'int64' => $faker->numberBetween(0, Consts::PHP_INT64_MAX),
                        'boolean' => $faker->boolean(),
                        'string' => $faker->text(150),
                        'int32' => $faker->numberBetween(0, Consts::PHP_INT32_MAX),
                        'list_of_int' => array_map(
                            static fn($i) => $faker->numberBetween(0, Consts::PHP_INT32_MAX),
                            range(1, generate_random_int(2, 10)),
                        ),
                        'list_of_string' => array_map(
                            static fn($i) => $faker->text(10),
                            range(1, generate_random_int(2, 10)),
                        ),
                    ],
                ],
            ],
            range(1, 100),
        ));

        $writer->write($path, $schema, $inputData);

        static::assertSame(
            $inputData,
            iterator_to_array(
                new Reader(engine: $engine)
                    ->read($path)
                    ->values(),
            ),
        );
        static::assertFileExists($path);
    }

    #[Group('zstd-extension')]
    #[DataProvider('engine_provider')]
    public function test_writing_and_reading_file_with_zstd_compression(string $engineClass): void
    {
        $engine = ParquetEngineMother::create($engineClass);
        if (!extension_loaded('zstd')) {
            static::markTestSkipped('The Zstd extension is not available');
        }

        $path = TestParquetFile::path($this);

        $writer = new Writer(compression: Compressions::ZSTD, engine: $engine);

        $schema = Schema::with(NestedColumn::struct('struct', [
            FlatColumn::int64('int64'),
            FlatColumn::boolean('boolean'),
            FlatColumn::string('string'),
            FlatColumn::int32('int32'),
            NestedColumn::list('list_of_int', ListElement::int32()),
            NestedColumn::list('list_of_string', ListElement::string()),
        ]));

        $faker = Factory::create();
        $inputData = array_merge(...array_map(
            static fn(int $i): array => [
                [
                    'struct' => [
                        'int64' => $faker->numberBetween(0, Consts::PHP_INT64_MAX),
                        'boolean' => $faker->boolean(),
                        'string' => $faker->text(150),
                        'int32' => $faker->numberBetween(0, Consts::PHP_INT32_MAX),
                        'list_of_int' => array_map(
                            static fn($i) => $faker->numberBetween(0, Consts::PHP_INT32_MAX),
                            range(1, generate_random_int(2, 10)),
                        ),
                        'list_of_string' => array_map(
                            static fn($i) => $faker->text(10),
                            range(1, generate_random_int(2, 10)),
                        ),
                    ],
                ],
            ],
            range(1, 100),
        ));

        $writer->write($path, $schema, $inputData);

        static::assertSame(
            $inputData,
            iterator_to_array(
                new Reader(engine: $engine)
                    ->read($path)
                    ->values(),
            ),
        );
        static::assertFileExists($path);
    }
}
