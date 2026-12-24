<?php

declare(strict_types=1);

namespace Flow\ETL\Tests\Unit\IO\Floe;

use Flow\ETL\Foundation\Exception\InferredSchemaException;
use Flow\ETL\IO\Extractor\Criteria;
use Flow\ETL\IO\Extractor\File\DerivedSchema;
use Flow\ETL\IO\Extractor\File\ReadWindow;
use Flow\ETL\IO\Extractor\File\SkippedRows;
use Flow\ETL\IO\Extractor\File\SourceFile;
use Flow\ETL\IO\Floe\FloeFileBatches;
use Flow\ETL\Storage\Floe\Format;
use Flow\ETL\Tests\Context\FileColumnsContext;
use Flow\ETL\Tests\Context\FloeFilesContext;
use Flow\ETL\Tests\Double\CountingFilesystem;
use Flow\ETL\Tests\FlowTestCase;
use Flow\ETL\Tests\Mother\FileReadMother;
use Flow\ETL\Values\Column\Frame\NoopCodec;
use Flow\ETL\Values\Column\PhpBackend;
use Flow\ETL\Values\Rows;
use Flow\Filesystem\Filesystem;
use Flow\Filesystem\Stream\NativeLocalSourceStream;
use PHPUnit\Framework\Attributes\TestWith;

use function array_fill;
use function array_last;
use function array_map;
use function Flow\ETL\DSL\array_to_rows;
use function Flow\ETL\DSL\int_schema;
use function Flow\ETL\DSL\lit;
use function Flow\ETL\DSL\ref;
use function Flow\ETL\DSL\schema;
use function Flow\ETL\DSL\str_schema;
use function Flow\Filesystem\DSL\memory_filesystem;
use function Flow\Filesystem\DSL\path;
use function fopen;
use function ftell;
use function fwrite;
use function iterator_to_array;
use function str_repeat;

final class FloeFileBatchesTest extends FlowTestCase
{
    public function test_an_offset_that_covers_the_file_skips_it_and_yields_its_row_count(): void
    {
        $filesystem = memory_filesystem();
        FloeFilesContext::writeFiles($filesystem, ['memory://a.floe' => array_to_rows([
            ['id' => 1],
            ['id' => 2],
            ['id' => 3],
        ], schema(int_schema('id')))]);
        $file = new FloeFileBatches(new NoopCodec(), 65536, null)->batches(
            FileReadMother::of(schema(int_schema('id')), FileColumnsContext::discovering(names: []), 10, $filesystem),
            new Criteria(),
            new SourceFile(path('memory://a.floe')),
            schema(int_schema('id')),
            new PhpBackend(),
            new ReadWindow(3),
        );

        static::assertEquals([new SkippedRows(3)], iterator_to_array($file, false));
    }

    public function test_an_offset_past_the_file_skips_only_its_row_count(): void
    {
        $filesystem = memory_filesystem();
        FloeFilesContext::writeFiles($filesystem, ['memory://a.floe' => array_to_rows([
            ['id' => 1],
            ['id' => 2],
            ['id' => 3],
        ], schema(int_schema('id')))]);
        $file = new FloeFileBatches(new NoopCodec(), 65536, null)->batches(
            FileReadMother::of(schema(int_schema('id')), FileColumnsContext::discovering(names: []), 10, $filesystem),
            new Criteria(),
            new SourceFile(path('memory://a.floe')),
            schema(int_schema('id')),
            new PhpBackend(),
            new ReadWindow(5),
        );

        static::assertEquals([new SkippedRows(3)], iterator_to_array($file, false));
    }

    public function test_no_offset_skips_nothing(): void
    {
        $filesystem = memory_filesystem();
        FloeFilesContext::writeFiles($filesystem, ['memory://a.floe' => array_to_rows([
            ['id' => 1],
            ['id' => 2],
        ], schema(int_schema('id')))]);
        $file = new FloeFileBatches(new NoopCodec(), 65536, null)->batches(
            FileReadMother::of(schema(int_schema('id')), FileColumnsContext::discovering(names: []), 10, $filesystem),
            new Criteria(),
            new SourceFile(path('memory://a.floe')),
            schema(int_schema('id')),
            new PhpBackend(),
            new ReadWindow(0),
        );

        static::assertSame(
            [[['id' => 1], ['id' => 2]]],
            array_map(
                static fn(Rows|SkippedRows $batch): array => (
                    $batch instanceof Rows ? $batch->toArray() : ['skipped' => $batch->count]
                ),
                iterator_to_array($file, false),
            ),
        );
    }

    public function test_an_offset_inside_the_file_starts_the_read_there_and_is_consumed(): void
    {
        $filesystem = memory_filesystem();
        FloeFilesContext::writeFiles($filesystem, ['memory://a.floe' => array_to_rows([
            ['id' => 1],
            ['id' => 2],
            ['id' => 3],
        ], schema(int_schema('id')))]);
        $file = new FloeFileBatches(new NoopCodec(), 65536, null)->batches(
            FileReadMother::of(schema(int_schema('id')), FileColumnsContext::discovering(names: []), 10, $filesystem),
            new Criteria(),
            new SourceFile(path('memory://a.floe')),
            schema(int_schema('id')),
            new PhpBackend(),
            new ReadWindow(1),
        );

        static::assertSame(
            [['skipped' => 1], [['id' => 2], ['id' => 3]]],
            array_map(
                static fn(Rows|SkippedRows $batch): array => (
                    $batch instanceof Rows ? $batch->toArray() : ['skipped' => $batch->count]
                ),
                iterator_to_array($file, false),
            ),
        );
    }

    public function test_beside_a_conjunct_it_answers_no_row_so_it_leaves_the_offset_and_the_limit_to_the_loop(): void
    {
        $filesystem = memory_filesystem();
        FloeFilesContext::writeFiles($filesystem, ['memory://a.floe' => array_to_rows([
            ['id' => 1],
            ['id' => 2],
            ['id' => 3],
        ], schema(int_schema('id')))]);
        $file = new FloeFileBatches(new NoopCodec(), 65536, null)->batches(
            FileReadMother::of(schema(int_schema('id')), FileColumnsContext::discovering(names: []), 10, $filesystem),
            new Criteria(conjuncts: [ref('id')->greaterThan(lit(1))]),
            new SourceFile(path('memory://a.floe')),
            schema(int_schema('id')),
            new PhpBackend(),
            new ReadWindow(1, 1),
        );

        static::assertSame(
            [[['id' => 1], ['id' => 2], ['id' => 3]]],
            array_map(static fn(Rows $rows): array => $rows->toArray(), FloeFilesContext::rows($file)),
        );
    }

    public function test_a_file_narrower_than_the_body_is_padded_with_nulls(): void
    {
        $filesystem = memory_filesystem();
        FloeFilesContext::writeFiles($filesystem, ['memory://a.floe' => array_to_rows([[
            'id' => 1,
        ]], schema(int_schema('id')))]);

        static::assertSame(
            [[['id' => 1, 'name' => null]]],
            array_map(
                static fn(Rows $rows): array => $rows->toArray(),
                FloeFilesContext::rows(new FloeFileBatches(new NoopCodec(), 65536, null)->batches(
                    FileReadMother::of(
                        schema(int_schema('id'), str_schema('name', nullable: true)),
                        FileColumnsContext::discovering(names: []),
                        10,
                        $filesystem,
                    ),
                    new Criteria(),
                    new SourceFile(path('memory://a.floe')),
                    schema(int_schema('id'), str_schema('name', nullable: true)),
                    new PhpBackend(),
                    new ReadWindow(),
                )),
            ),
        );
    }

    public function test_a_file_that_diverges_from_the_derived_schema_is_refused_and_closed(): void
    {
        $filesystem = new CountingFilesystem(memory_filesystem());
        FloeFilesContext::writeFiles($filesystem, ['memory://b.floe' => array_to_rows([[
            'name' => 'x',
        ]], schema(str_schema('name')))]);

        try {
            iterator_to_array(new FloeFileBatches(
                new NoopCodec(),
                65536,
                new DerivedSchema(schema(int_schema('id')), 'memory://a.floe'),
            )->batches(
                FileReadMother::of(
                    schema(int_schema('id')),
                    FileColumnsContext::discovering(names: []),
                    10,
                    $filesystem,
                ),
                new Criteria(),
                new SourceFile(path('memory://b.floe')),
                schema(int_schema('id')),
                new PhpBackend(),
                new ReadWindow(),
            ));
            static::fail('a diverging file must be refused');
        } catch (InferredSchemaException) {
            static::assertSame($filesystem->readFromCalls, $filesystem->closedStreams());
        }
    }

    #[TestWith([100_000, 65_536])]
    #[TestWith([16_384, 16_384])]
    public function test_a_local_file_is_read_in_blocks_of_at_most_64_kib(int $chunkSize, int $block): void
    {
        $memory = memory_filesystem();
        $rows = array_to_rows([['s' => str_repeat('x', 10_000)]], schema(str_schema('s')));
        FloeFilesContext::writeSectioned($memory, 'memory://a.floe', ...array_fill(0, 20, $rows));
        $handle = fopen('php://memory', 'w+b');
        fwrite($handle, $memory->readFrom(path('memory://a.floe'))->content());
        $filesystem = $this->createStub(Filesystem::class);
        $filesystem->method('readFrom')->willReturn(new NativeLocalSourceStream(path('/a.floe'), $handle));

        $batches = new FloeFileBatches(new NoopCodec(), $chunkSize, null)->batches(
            FileReadMother::of($rows->schema(), FileColumnsContext::discovering(names: []), 10, $filesystem),
            new Criteria(),
            new SourceFile(path('/a.floe')),
            $rows->schema(),
            new PhpBackend(),
            new ReadWindow(),
        );
        $batches->current();

        static::assertSame(Format::HEADER_LENGTH + $block, ftell($handle));
    }

    public function test_a_stream_that_is_not_local_is_read_in_blocks_of_the_given_size(): void
    {
        $filesystem = new CountingFilesystem(memory_filesystem());
        $rows = array_to_rows([['s' => str_repeat('x', 10_000)]], schema(str_schema('s')));
        FloeFilesContext::writeSectioned($filesystem, 'memory://a.floe', ...array_fill(0, 20, $rows));
        $filesystem->openedStreams = [];
        $batches = new FloeFileBatches(new NoopCodec(), 100_000, null)->batches(
            FileReadMother::of($rows->schema(), FileColumnsContext::discovering(names: []), 10, $filesystem),
            new Criteria(),
            new SourceFile(path('memory://a.floe')),
            $rows->schema(),
            new PhpBackend(),
            new ReadWindow(),
        );
        $batches->current();

        static::assertSame(100_000, array_last($filesystem->openedStreams[0]->reads));
    }
}
