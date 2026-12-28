<?php

declare(strict_types=1);

namespace Flow\Parquet\Tests\Integration\IO;

use Faker\Factory;
use Flow\Parquet\Consts;
use Flow\Parquet\Engine\PhpParquetEngine;
use Flow\Parquet\Exception\ValidationException;
use Flow\Parquet\Option;
use Flow\Parquet\Options;
use Flow\Parquet\ParquetFile\Encodings;
use Flow\Parquet\ParquetFile\Schema;
use Flow\Parquet\ParquetFile\Schema\FlatColumn;
use Flow\Parquet\ParquetFile\Schema\MapKey;
use Flow\Parquet\ParquetFile\Schema\MapValue;
use Flow\Parquet\ParquetFile\Schema\NestedColumn;
use Flow\Parquet\Reader;
use Flow\Parquet\Tests\Context\TestParquetFile;
use Flow\Parquet\Tests\Mother\ParquetEngineMother;
use Flow\Parquet\Writer;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\Attributes\TestWith;

use function array_map;
use function array_merge;
use function Flow\ETL\DSL\generate_random_int;
use function iterator_to_array;
use function range;

class MapsWritingTest extends ParquetIntegrationTestCase
{
    #[TestWith([true])]
    #[TestWith([false])]
    public function test_writing_a_text_key_map_with_integer_keys(bool $validate): void
    {
        $path = TestParquetFile::path($this);
        $rows = [['m' => [1 => 'x', 'b' => 'y']], ['m' => [-1 => 'a']]];

        new Writer(
            options: Options::default()->set(Option::VALIDATE_DATA, $validate),
            engine: new PhpParquetEngine(),
        )->write($path, Schema::with(NestedColumn::map('m', MapKey::string(), MapValue::string())), $rows);

        static::assertSame(
            $rows,
            iterator_to_array(
                new Reader(engine: new PhpParquetEngine())
                    ->read($path)
                    ->values(),
            ),
        );
    }

    #[TestWith([true])]
    #[TestWith([false])]
    public function test_writing_a_json_key_map_with_an_integer_key(bool $validate): void
    {
        $path = TestParquetFile::path($this);
        $rows = [['m' => [1 => 'x', '"b"' => 'y']]];

        new Writer(
            options: Options::default()->set(Option::VALIDATE_DATA, $validate),
            engine: new PhpParquetEngine(),
        )->write(
            $path,
            Schema::with(NestedColumn::map(
                'm',
                new MapKey(FlatColumn::json('key')->makeRequired()),
                MapValue::string(),
            )),
            $rows,
        );

        static::assertSame(
            $rows,
            iterator_to_array(
                new Reader(engine: new PhpParquetEngine())
                    ->read($path)
                    ->values(),
            ),
        );
    }

    #[TestWith([true, 'int is not a UUID of 32 hexadecimal digits'])]
    #[TestWith([false, 'UUID must be written as a string or Stringable object'])]
    public function test_an_integer_key_of_a_uuid_key_map_is_refused(bool $validate, string $message): void
    {
        $this->expectExceptionMessageIsOrContains($message);

        new Writer(
            options: Options::default()->set(Option::VALIDATE_DATA, $validate),
            engine: new PhpParquetEngine(),
        )->write(
            TestParquetFile::path($this),
            Schema::with(NestedColumn::map('m', MapKey::uuid(), MapValue::string())),
            [['m' => [1 => 'x']]],
        );
    }

    #[TestWith([true])]
    #[TestWith([false])]
    public function test_writing_an_integer_key_map(bool $validate): void
    {
        $path = TestParquetFile::path($this);
        $rows = [['m' => [1 => 'x', 7 => 'y']]];

        new Writer(
            options: Options::default()->set(Option::VALIDATE_DATA, $validate),
            engine: new PhpParquetEngine(),
        )->write($path, Schema::with(NestedColumn::map('m', MapKey::int64(), MapValue::string())), $rows);

        static::assertSame(
            $rows,
            iterator_to_array(
                new Reader(engine: new PhpParquetEngine())
                    ->read($path)
                    ->values(),
            ),
        );
    }

    #[TestWith([Encodings::PLAIN])]
    #[TestWith([Encodings::RLE_DICTIONARY])]
    #[TestWith([Encodings::DELTA_BYTE_ARRAY])]
    public function test_a_fixed_length_key_of_the_wrong_length_is_refused_without_validation(Encodings $encoding): void
    {
        $this->expectException(ValidationException::class);
        $this->expectExceptionMessageIsOrContains(
            'Column "m.key_value.key": a FIXED_LEN_BYTE_ARRAY(4) value is 1 bytes long',
        );

        new Writer(options: Options::default()->set(Option::VALIDATE_DATA, false)->set(Option::COLUMNS_ENCODINGS, [
            'm.key_value.key' => $encoding,
        ]), engine: new PhpParquetEngine())->write(
            TestParquetFile::path($this),
            Schema::with(NestedColumn::map(
                'm',
                new MapKey(FlatColumn::fixedSizeByteArray('key', 4)->makeRequired()),
                MapValue::string(),
            )),
            [['m' => ['abcd' => 'ok']], ['m' => [1 => 'x']]],
        );
    }

    #[DataProvider('engine_provider')]
    public function test_writing_empty_map_of_int_int(string $engineClass): void
    {
        $engine = ParquetEngineMother::create($engineClass);
        $path = TestParquetFile::path($this);

        $writer = new Writer(engine: $engine);
        $schema = Schema::with(NestedColumn::map('map_int_int', MapKey::int32(), MapValue::int32()));

        $inputData = array_merge(...array_map(
            static fn(): array => [
                [
                    'map_int_int' => [],
                ],
            ],
            range(1, 10),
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
    }

    #[DataProvider('engine_provider')]
    public function test_writing_map_of_int_int(string $engineClass): void
    {
        $engine = ParquetEngineMother::create($engineClass);
        $path = TestParquetFile::path($this);

        $writer = new Writer(engine: $engine);
        $schema = Schema::with(NestedColumn::map('map_int_int', MapKey::int32(), MapValue::int32()));

        $faker = Factory::create();
        $inputData = array_merge(...array_map(
            static fn(int $i): array => [
                [
                    'map_int_int' => array_merge(...array_map(
                        static fn($i) => [$i => $faker->numberBetween(0, Consts::PHP_INT32_MAX)],
                        range(1, generate_random_int(2, 10)),
                    )),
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
    }

    #[DataProvider('engine_provider')]
    public function test_writing_map_of_int_int_with_all_maps_null(string $engineClass): void
    {
        $engine = ParquetEngineMother::create($engineClass);
        $path = TestParquetFile::path($this);

        $writer = new Writer(engine: $engine);
        $schema = Schema::with(NestedColumn::map('map_int_int', MapKey::int32(), MapValue::int32()));

        $inputData = array_merge(...array_map(
            static fn(): array => [
                [
                    'map_int_int' => null,
                ],
            ],
            range(1, 10),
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
    }

    #[DataProvider('engine_provider')]
    public function test_writing_map_of_int_string(string $engineClass): void
    {
        $engine = ParquetEngineMother::create($engineClass);
        $path = TestParquetFile::path($this);

        $writer = new Writer(engine: $engine);
        $schema = Schema::with(NestedColumn::map('map_int_string', MapKey::int32(), MapValue::string()));

        $faker = Factory::create();
        $inputData = array_merge(...array_map(
            static fn(int $i): array => [
                [
                    'map_int_string' => array_merge(...array_map(
                        static fn($i) => [$i => $faker->text(10)],
                        range(1, generate_random_int(2, 10)),
                    )),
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
    }

    #[DataProvider('engine_provider')]
    public function test_writing_map_of_string_decimal(string $engineClass): void
    {
        $engine = ParquetEngineMother::create($engineClass);
        $path = TestParquetFile::path($this);

        $writer = new Writer(engine: $engine);
        $schema = Schema::with(NestedColumn::map('rates', MapKey::string(), MapValue::decimal(18, 2)));

        $inputData = [['rates' => ['usd' => 123.45]]];

        $writer->write($path, $schema, $inputData);

        static::assertSame(
            $inputData,
            iterator_to_array(
                new Reader(engine: $engine)
                    ->read($path)
                    ->values(),
            ),
        );
    }

    #[DataProvider('engine_provider')]
    public function test_writing_nullable_map_of_int_int(string $engineClass): void
    {
        $engine = ParquetEngineMother::create($engineClass);
        $path = TestParquetFile::path($this);

        $writer = new Writer(engine: $engine);
        $schema = Schema::with(NestedColumn::map('map_int_int', MapKey::int32(), MapValue::int32()));

        $faker = Factory::create();
        $inputData = array_merge(...array_map(
            static fn(int $i): array => [
                [
                    'map_int_int' => ($i % 2) === 0
                        ? array_merge(...array_map(
                            static fn($i) => [$i => $faker->numberBetween(0, Consts::PHP_INT32_MAX)],
                            range(1, generate_random_int(2, 10)),
                        ))
                        : null,
                ],
            ],
            range(0, 99),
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
    }
}
