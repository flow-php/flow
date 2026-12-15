<?php

declare(strict_types=1);

namespace Flow\Parquet\Tests\Integration\Engine;

use Flow\Parquet\Engine\PhpParquetEngine;
use Flow\Parquet\Engine\RustParquetEngine;
use Flow\Parquet\Exception\ValidationException;
use Flow\Parquet\Option;
use Flow\Parquet\Options;
use Flow\Parquet\ParquetFile\Compressions;
use Flow\Parquet\ParquetFile\Schema;
use Flow\Parquet\ParquetFile\Schema\FlatColumn;
use Flow\Parquet\Reader;
use Flow\Parquet\Tests\Context\ColumnDoor;
use Flow\Parquet\Tests\Context\EveryType;
use Flow\Parquet\Tests\Context\MemoryParquetFile;
use Flow\Parquet\Tests\Context\ParquetRows;
use Flow\Parquet\Tests\Context\WriteAcceptance;
use Flow\Parquet\Tests\Mother\ParquetEngineMother;
use Flow\Parquet\Writer;
use Generator;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\Attributes\Group;
use PHPUnit\Framework\Attributes\RequiresPhpExtension;
use PHPUnit\Framework\Attributes\TestWith;
use PHPUnit\Framework\TestCase;
use Throwable;

use function array_fill;
use function array_fill_keys;
use function array_map;
use function chr;
use function range;
use function str_pad;
use function str_repeat;
use function var_export;

#[Group('native-extension')]
#[RequiresPhpExtension('arrow')]
final class RustLibWriteParityTest extends TestCase
{
    /**
     * @return Generator<string, array{string, string}>
     */
    public static function cells(): Generator
    {
        foreach (WriteAcceptance::targets() as $target) {
            foreach (WriteAcceptance::inputs() as $input) {
                yield "{$target} <- {$input}" => [$target, $input];
            }
        }
    }

    #[DataProvider('cells')]
    public function test_both_writers_accept_and_refuse_the_same(string $target, string $input): void
    {
        $written = [];

        foreach ([
            'php' => Writer::php(),
            'native' => new Writer(engine: new RustParquetEngine()),
        ] as $engine => $writer) {
            try {
                $written[$engine] = MemoryParquetFile::written(
                    $writer,
                    Schema::with(WriteAcceptance::target($target)),
                    [['c' => WriteAcceptance::input($input)]],
                );
            } catch (Throwable) {
                $written[$engine] = null;
            }
        }

        static::assertSame($written['php'] === null, $written['native'] === null);

        if ($written['php'] !== null && $written['native'] !== null) {
            static::assertSame(
                var_export(ParquetRows::read(MemoryParquetFile::read(Reader::php(), $written['php']), 1), true),
                var_export(ParquetRows::read(MemoryParquetFile::read(Reader::php(), $written['native']), 1), true),
            );
        }
    }

    #[DataProvider('cells')]
    public function test_the_column_door_accepts_and_refuses_what_the_row_door_does(string $target, string $input): void
    {
        foreach ([new PhpParquetEngine(), new RustParquetEngine()] as $engine) {
            $outcomes = [];

            foreach (['batch', 'columns'] as $door) {
                $stream = ColumnDoor::stream();

                try {
                    $file = ColumnDoor::open($engine, $stream, Schema::with(WriteAcceptance::target($target)));
                    $door === 'batch'
                        ? $file->writeBatch([['c' => WriteAcceptance::input($input)]])
                        : $file->writeColumns(['c' => [WriteAcceptance::input($input)]]);
                    $file->close();
                    $outcomes[$door] = var_export(ColumnDoor::read($stream), true);
                } catch (Throwable $refusal) {
                    $outcomes[$door] = $refusal::class . ': ' . $refusal->getMessage();
                }
            }

            static::assertSame($outcomes['batch'], $outcomes['columns'], $engine::class);
        }
    }

    /**
     * The values PhpParquetEngine used to write wrongly (#27, #28, #16).
     *
     * @return Generator<string, array{string, string}>
     */
    public static function wrongly_written(): Generator
    {
        yield 'INT32 out of range' => ['INT32', 'int 4000000000'];
        yield 'INT_8 out of range' => ['INT32 INT_8', 'int PHP_INT_MAX'];
        yield 'UINT_32 negative' => ['INT32 UINT_32', 'int -1'];
        yield 'UINT_64 negative' => ['INT64 UINT_64', 'int -1'];
        yield 'UUID of 16 raw bytes' => ['UUID', 'string 16 bytes'];
        yield 'FIXED(4) of 5 bytes' => ['FIXED(4)', 'string 5 bytes'];
        yield 'FIXED(4) of 36 bytes' => ['FIXED(4)', 'string 36 uuid'];
        yield 'invalid UTF-8 into STRING' => ['STRING', 'string \xFF\xFE'];
        yield 'invalid UTF-8 into JSON' => ['JSON', 'string \xFF\xFE'];
        yield 'invalid UTF-8 into ENUM' => ['ENUM', 'string \xFF\xFE'];
    }

    #[DataProvider('wrongly_written')]
    public function test_the_php_engine_refuses_what_it_used_to_write_wrongly(string $target, string $input): void
    {
        $this->expectException(ValidationException::class);
        $this->expectExceptionMessageIsOrContains('Column "c" row 0: ');

        MemoryParquetFile::written(Writer::php(), Schema::with(WriteAcceptance::target($target)), [[
            'c' => WriteAcceptance::input($input),
        ]]);
    }

    public function test_every_type_writes_the_same_through_both_writers(): void
    {
        $php = MemoryParquetFile::written(Writer::php(), EveryType::schema(), EveryType::rows());
        $native = MemoryParquetFile::written(
            new Writer(engine: new RustParquetEngine()),
            EveryType::schema(),
            EveryType::rows(),
        );

        static::assertSame(
            var_export(ParquetRows::read(MemoryParquetFile::read(Reader::php(), $php), 3), true),
            var_export(ParquetRows::read(MemoryParquetFile::read(Reader::php(), $native), 3), true),
        );
    }

    public function test_a_one_byte_row_group_limit_cuts_every_row_alone_on_both_engines(): void
    {
        $groups = [];

        foreach (['php' => new PhpParquetEngine(), 'native' => new RustParquetEngine()] as $name => $engine) {
            $groups[$name] = MemoryParquetFile::rowGroupRows(
                new Writer(options: new Options()->set(Option::ROW_GROUP_SIZE_BYTES, 1), engine: $engine),
                Schema::with(FlatColumn::int64('id')),
                array_map(static fn(int $id): array => ['id' => $id], range(1, 1000)),
            );
        }

        static::assertSame(array_fill(0, 1000, 1), $groups['php']);
        static::assertSame($groups['php'], $groups['native']);
    }

    public function test_a_row_count_limit_cuts_the_same_rows_on_both_engines(): void
    {
        $groups = [];

        foreach (['php' => new PhpParquetEngine(), 'native' => new RustParquetEngine()] as $name => $engine) {
            $groups[$name] = MemoryParquetFile::rowGroupRows(
                new Writer(options: new Options()->set(Option::ROW_GROUP_MAXIMUM_ROWS_COUNT, 7), engine: $engine),
                Schema::with(FlatColumn::string('payload')),
                array_map(
                    static fn(int $id): array => ['payload' => str_pad((string) $id, 10 * 1024, 'x')],
                    range(1, 50),
                ),
            );
        }

        static::assertSame([7, 7, 7, 7, 7, 7, 7, 1], $groups['php']);
        static::assertSame($groups['php'], $groups['native']);
    }

    #[TestWith([1])]
    #[TestWith([64])]
    public function test_a_byte_limit_at_a_multiple_of_the_row_size_cuts_the_same_rows_on_both_engines(
        int $columns,
    ): void {
        $schema = Schema::with(...array_map(
            static fn(int $c): FlatColumn => FlatColumn::int64("c{$c}"),
            range(1, $columns),
        ));
        $rows = array_map(
            static fn(int $id): array => array_fill_keys(
                array_map(static fn(int $c): string => "c{$c}", range(1, $columns)),
                $id,
            ),
            range(1, 100),
        );
        $options = new Options()->set(Option::DICTIONARY_ENABLED, false)->set(
            Option::ROW_GROUP_SIZE_BYTES,
            10 * 16 * $columns,
        );
        $groups = [];

        foreach (['php' => new PhpParquetEngine(), 'native' => new RustParquetEngine()] as $name => $engine) {
            $groups[$name] = MemoryParquetFile::rowGroupRows(
                new Writer(Compressions::UNCOMPRESSED, $options, $engine),
                $schema,
                $rows,
            );
        }

        static::assertSame($groups['php'], $groups['native']);
    }

    #[TestWith([PhpParquetEngine::class])]
    #[TestWith([RustParquetEngine::class])]
    public function test_a_row_group_never_exceeds_the_byte_limit_by_more_than_one_row(string $engine): void
    {
        $rows = array_map(
            static fn(int $id): array => [
                'id' => $id,
                'payload' => str_repeat(chr(65 + ($id % 26)), [100, 300, 500][$id % 3]),
            ],
            range(1, 2000),
        );
        $largestRow = 8 + 4 + 500;
        $file = MemoryParquetFile::read(Reader::php(), MemoryParquetFile::written(
            new Writer(
                Compressions::UNCOMPRESSED,
                new Options()->set(Option::ROW_GROUP_SIZE_BYTES, 32 * 1024),
                ParquetEngineMother::create($engine),
            ),
            Schema::with(FlatColumn::int64('id'), FlatColumn::string('payload')),
            $rows,
        ));

        foreach ($file->metadata()->rowGroups()->all() as $group) {
            if ($group->rowsCount() > 1) {
                static::assertLessThanOrEqual((32 * 1024) + $largestRow, $group->totalByteSize());
            }
        }
    }
}
