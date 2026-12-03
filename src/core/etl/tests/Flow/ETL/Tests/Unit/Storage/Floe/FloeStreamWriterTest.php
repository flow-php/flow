<?php

declare(strict_types=1);

namespace Flow\ETL\Tests\Unit\Storage\Floe;

use Flow\ETL\Foundation\Exception\InvalidArgumentException;
use Flow\ETL\Foundation\Exception\OffsetOverflow;
use Flow\ETL\Storage\Floe\Exception\IncompatibleSchemaException;
use Flow\ETL\Storage\Floe\FloeFiles;
use Flow\ETL\Storage\Floe\FloeStreamWriter;
use Flow\ETL\Storage\Floe\Format;
use Flow\ETL\Storage\Floe\Options;
use Flow\ETL\Tests\Context\FloeStreamReaderContext;
use Flow\ETL\Tests\Double\CodecStub;
use Flow\ETL\Tests\Double\OverflowingColumnStub;
use Flow\ETL\Values\Column\AdaptiveBackend;
use Flow\ETL\Values\Column\Frame\FloeException;
use Flow\ETL\Values\Column\PhpBackend;
use Flow\ETL\Values\Rows;
use Flow\ETL\Values\Schema\Metadata;
use PHPUnit\Framework\TestCase;

use function array_map;
use function array_merge;
use function Flow\ETL\DSL\array_to_rows;
use function Flow\ETL\DSL\int_schema;
use function Flow\ETL\DSL\rows;
use function Flow\ETL\DSL\schema;
use function Flow\ETL\DSL\str_schema;
use function Flow\Filesystem\DSL\memory_filesystem;
use function Flow\Filesystem\DSL\path;
use function iterator_to_array;

final class FloeStreamWriterTest extends TestCase
{
    public function test_create_on_stream_is_byte_identical_to_path_create(): void
    {
        $filesystem = memory_filesystem();
        $viaCreate = path('memory://via-create.floe');
        $viaStream = path('memory://via-stream.floe');
        $data = array_to_rows(
            [['id' => 1, 'name' => 'a'], ['id' => 2, 'name' => 'b']],
            schema(int_schema('id'), str_schema('name')),
        );
        $schema = $data->schema();

        $create = new FloeFiles($filesystem, new AdaptiveBackend())->create($viaCreate, $schema);
        $create->write($data);
        $create->close();

        $onStream = FloeStreamWriter::create($filesystem->writeTo($viaStream), $schema, new AdaptiveBackend());
        $onStream->write($data);
        $onStream->close();

        static::assertSame($filesystem->readFrom($viaCreate)->content(), $filesystem->readFrom($viaStream)->content());
    }

    public function test_small_buffer_size_produces_byte_identical_output(): void
    {
        $filesystem = memory_filesystem();
        $default = path('memory://default-buffer.floe');
        $tiny = path('memory://tiny-buffer.floe');
        $data = array_to_rows(
            [['id' => 1, 'name' => 'alpha'], ['id' => 2, 'name' => 'beta'], ['id' => 3, 'name' => 'gamma']],
            schema(int_schema('id'), str_schema('name')),
        );

        $schema = $data->schema();

        $defaultWriter = FloeStreamWriter::create($filesystem->writeTo($default), $schema, new AdaptiveBackend());
        $defaultWriter->write($data);
        $defaultWriter->close();

        $tinyWriter = FloeStreamWriter::create(
            $filesystem->writeTo($tiny),
            $schema,
            new AdaptiveBackend(),
            new Options(bufferSize: 4),
        );
        $tinyWriter->write($data);
        $tinyWriter->close();

        static::assertSame($filesystem->readFrom($default)->content(), $filesystem->readFrom($tiny)->content());
    }

    public function test_create_on_stream_round_trips(): void
    {
        $filesystem = memory_filesystem();
        $path = path('memory://on-stream.floe');

        $data = array_to_rows([['id' => 1], ['id' => 2], ['id' => 3]], schema(int_schema('id')));

        $writer = FloeStreamWriter::create(
            $filesystem->writeTo($path),
            $data->schema(),
            new AdaptiveBackend(),
            metadata: Metadata::fromArray(['source' => 'stream']),
        );
        $writer->write($data);
        $writer->close();

        $footer = FloeStreamReaderContext::footer($filesystem, $path);

        static::assertSame(3, $footer->statistics->rows);
        static::assertSame(['source' => 'stream'], $footer->metadata->normalize());
        static::assertSame(
            [Format::FRAME_BATCH, Format::FRAME_FOOTER],
            FloeStreamReaderContext::frameTypes($filesystem, $path),
        );
    }

    public function test_a_section_counts_the_rows_of_every_batch_and_the_byte_size_excludes_the_header(): void
    {
        $filesystem = memory_filesystem();
        $path = path('memory://counted.floe');

        $writer = FloeStreamWriter::create(
            $filesystem->writeTo($path),
            schema(int_schema('id')),
            new AdaptiveBackend(),
        );
        $writer->write(array_to_rows([['id' => 1]], schema(int_schema('id'))));
        $writer->write(array_to_rows([['id' => 2], ['id' => 3]], schema(int_schema('id'))));
        $writer->close();

        $footer = FloeStreamReaderContext::footer($filesystem, $path);

        static::assertSame(3, $footer->sections[0]->rowCount);
        static::assertSame(
            ($filesystem->status($path)->size ?? 0) - Format::HEADER_LENGTH - Format::FRAME_HEADER_LENGTH
                - strlen($footer->toJson())
            - Format::TRAILER_LENGTH,
            $footer->statistics->byteSize,
        );
    }

    public function test_create_with_non_noop_codec_throws(): void
    {
        $this->expectException(FloeException::class);
        $this->expectExceptionMessageIsOrContains('supports only the no-op codec, got codec 0x05');

        FloeStreamWriter::create(
            memory_filesystem()->writeTo(path('memory://codec.floe')),
            schema(),
            new AdaptiveBackend(),
            new Options(codec: new CodecStub(0x05)),
        );
    }

    public function test_a_multi_batch_session_reads_back_the_rows_of_a_single_batch(): void
    {
        $filesystem = memory_filesystem();
        $multi = path('memory://multi-batch.floe');
        $single = path('memory://single-batch.floe');

        $data = array_to_rows(
            [['id' => 1, 'name' => 'a'], ['id' => 2, 'name' => 'b']],
            schema(int_schema('id'), str_schema('name')),
        );
        $schema = $data->schema();

        $multiWriter = FloeStreamWriter::create($filesystem->writeTo($multi), $schema, new AdaptiveBackend());
        $multiWriter->write(array_to_rows([['id' => 1, 'name' => 'a']], schema(int_schema('id'), str_schema('name'))));
        $multiWriter->write(array_to_rows([['id' => 2, 'name' => 'b']], schema(int_schema('id'), str_schema('name'))));
        $multiWriter->close();

        $singleWriter = FloeStreamWriter::create($filesystem->writeTo($single), $schema, new AdaptiveBackend());
        $singleWriter->write($data);
        $singleWriter->close();

        static::assertSame(
            [Format::FRAME_BATCH, Format::FRAME_BATCH, Format::FRAME_FOOTER],
            FloeStreamReaderContext::frameTypes($filesystem, $multi),
        );
        static::assertSame(
            new FloeFiles($filesystem, new AdaptiveBackend())
                ->read($single)
                ->rows()
                ->current()
                ->toArray(),
            array_merge(...array_map(
                static fn(Rows $batch) => $batch->toArray(),
                iterator_to_array(
                    new FloeFiles($filesystem, new AdaptiveBackend())
                        ->read($multi)
                        ->rows(),
                    false,
                ),
            )),
        );

        $footer = FloeStreamReaderContext::footer($filesystem, $multi);
        static::assertNotSame([], $footer->schema);
        static::assertCount(1, $footer->sections);
    }

    public function test_batch_omitting_a_nullable_session_column_is_accepted_and_round_trips(): void
    {
        $filesystem = memory_filesystem();
        $path = path('memory://subset.floe');

        $first = array_to_rows(
            [['id' => 1, 'name' => 'a']],
            schema(int_schema('id'), str_schema('name', nullable: true)),
        );

        $writer = FloeStreamWriter::create($filesystem->writeTo($path), $first->schema(), new AdaptiveBackend());
        $writer->write($first);
        $writer->write(array_to_rows([['id' => 2]], schema(int_schema('id'))));
        $writer->close();

        $footer = FloeStreamReaderContext::footer($filesystem, $path);
        static::assertSame(2, $footer->statistics->rows);
        static::assertNotSame([], $footer->schema);
        static::assertCount(2, FloeStreamReaderContext::readAll($filesystem, $path));
    }

    /**
     * b57, writer half: the old check walked the row's own values, so a column the row simply
     * omitted was never looked at and was encoded as VALUE_ABSENT under a NOT NULL declaration.
     */
    public function test_batch_omitting_a_not_null_session_column_is_refused(): void
    {
        $first = array_to_rows([['id' => 1, 'name' => 'a']], schema(int_schema('id'), str_schema('name')));

        $writer = FloeStreamWriter::create(
            memory_filesystem()->writeTo(path('memory://subset-not-null.floe')),
            $first->schema(),
            new AdaptiveBackend(),
        );
        $writer->write($first);

        $this->expectException(IncompatibleSchemaException::class);
        $this->expectExceptionMessageIsOrContains('Missing Definitions');

        $writer->write(array_to_rows([['id' => 2]], schema(int_schema('id'))));
    }

    public function test_batch_introducing_a_new_column_throws_naming_the_column(): void
    {
        $writer = FloeStreamWriter::create(
            memory_filesystem()->writeTo(path('memory://new-column.floe')),
            schema(int_schema('id')),
            new AdaptiveBackend(),
        );
        $writer->write(array_to_rows([['id' => 1]], schema(int_schema('id'))));

        $this->expectException(IncompatibleSchemaException::class);
        $this->expectExceptionMessageIsOrContains('new column "email"');

        $writer->write(array_to_rows([['id' => 2, 'email' => 'x']], schema(int_schema('id'), str_schema('email'))));
    }

    public function test_batch_with_an_incompatible_type_throws_naming_the_column(): void
    {
        $writer = FloeStreamWriter::create(
            memory_filesystem()->writeTo(path('memory://type-drift.floe')),
            schema(int_schema('id')),
            new AdaptiveBackend(),
        );
        $writer->write(array_to_rows([['id' => 1]], schema(int_schema('id'))));

        $this->expectException(IncompatibleSchemaException::class);
        $this->expectExceptionMessageIsOrContains('expected: id<integer>, given: id<string>');

        $writer->write(array_to_rows([['id' => 'x']], schema(str_schema('id'))));
    }

    public function test_new_column_message_names_the_session_schema_and_the_column(): void
    {
        $writer = FloeStreamWriter::create(
            memory_filesystem()->writeTo(path('memory://hint.floe')),
            schema(int_schema('id')),
            new AdaptiveBackend(),
        );
        $writer->write(array_to_rows([['id' => 1]], schema(int_schema('id'))));

        $this->expectException(IncompatibleSchemaException::class);
        $this->expectExceptionMessageIsOrContains(
            'Floe write session schema is fixed and this batch does not fit it: new column "email".',
        );

        $writer->write(array_to_rows([['id' => 2, 'email' => 'x']], schema(int_schema('id'), str_schema('email'))));
    }

    public function test_explicit_session_schema_is_used_for_the_footer(): void
    {
        $filesystem = memory_filesystem();
        $path = path('memory://explicit-schema.floe');

        $writer = FloeStreamWriter::create(
            $filesystem->writeTo($path),
            schema(int_schema('id'), str_schema('name')),
            new AdaptiveBackend(),
        );
        $writer->write(array_to_rows([['id' => 1, 'name' => 'a']], schema(int_schema('id'), str_schema('name'))));
        $writer->close();

        $fileSchema = FloeStreamReaderContext::footer($filesystem, $path)->schema();
        static::assertNotNull($fileSchema->findDefinition('id'));
        static::assertNotNull($fileSchema->findDefinition('name'));
    }

    public function test_empty_batch_writes_no_schema_or_section(): void
    {
        $filesystem = memory_filesystem();
        $path = path('memory://empty.floe');

        $writer = FloeStreamWriter::create($filesystem->writeTo($path), schema(), new AdaptiveBackend());
        $writer->write(rows(schema()));
        $writer->close();

        static::assertSame([Format::FRAME_FOOTER], FloeStreamReaderContext::frameTypes($filesystem, $path));

        $footer = FloeStreamReaderContext::footer($filesystem, $path);
        static::assertSame(0, $footer->statistics->rows);
        static::assertSame([], $footer->schema);
        static::assertCount(0, $footer->sections);
    }

    public function test_writing_a_column_name_with_invalid_utf8_throws(): void
    {
        $badRows = array_to_rows([['badÿname' => 'x']], schema(str_schema('badÿname')));

        $writer = FloeStreamWriter::create(
            memory_filesystem()->writeTo(path('memory://bad-name.floe')),
            $badRows->schema(),
            new AdaptiveBackend(),
        );

        $this->expectException(FloeException::class);
        $this->expectExceptionMessageIsOrContains('failed to encode schema as JSON');

        // the schema is stored only in the footer, so the pure PHP engine rejects it when the footer
        // is written, while the native engine rejects it earlier, when it encodes the batch
        $writer->write($badRows);
        $writer->close();
    }

    public function test_a_later_null_into_a_non_nullable_session_column_is_rejected(): void
    {
        $first = array_to_rows([['id' => 1, 'opt' => 'present']], schema(int_schema('id'), str_schema('opt')));

        $writer = FloeStreamWriter::create(
            memory_filesystem()->writeTo(path('memory://off-present-then-null.floe')),
            $first->schema(),
            new AdaptiveBackend(),
        );
        $writer->write($first);

        $this->expectException(IncompatibleSchemaException::class);
        $this->expectExceptionMessageIsOrContains('expected: opt<string>, given: opt<?string>');

        $writer->write(array_to_rows(
            [['id' => 2, 'opt' => null]],
            schema(int_schema('id'), str_schema('opt', nullable: true)),
        ));
    }

    public function test_validation_on_rejects_a_later_null_into_a_non_nullable_session_column(): void
    {
        $first = array_to_rows([['id' => 1, 'opt' => 'present']], schema(int_schema('id'), str_schema('opt')));

        $writer = FloeStreamWriter::create(
            memory_filesystem()->writeTo(path('memory://on-present-then-null.floe')),
            $first->schema(),
            new AdaptiveBackend(),
        );
        $writer->write($first);

        $this->expectException(IncompatibleSchemaException::class);

        $writer->write(array_to_rows(
            [['id' => 2, 'opt' => null]],
            schema(int_schema('id'), str_schema('opt', nullable: true)),
        ));
    }

    public function test_column_absent_from_the_session_schema_throws(): void
    {
        $writer = FloeStreamWriter::create(
            memory_filesystem()->writeTo(path('memory://off-new-column.floe')),
            schema(int_schema('a')),
            new AdaptiveBackend(),
        );

        $this->expectException(IncompatibleSchemaException::class);
        $this->expectExceptionMessageIsOrContains('new column "b"');

        $writer->write(array_to_rows([['a' => 1, 'b' => 2]], schema(int_schema('a'), int_schema('b'))));
    }

    public function test_an_overflowing_batch_is_split_in_halves(): void
    {
        $filesystem = memory_filesystem();
        $path = path('memory://split.floe');
        $schema = schema(int_schema('id'), str_schema('name'));
        $data = array_to_rows([
            ['id' => 1, 'name' => 'a'],
            ['id' => 2, 'name' => 'b'],
            ['id' => 3, 'name' => 'c'],
            ['id' => 4, 'name' => 'd'],
        ], $schema);
        $rows = Rows::fromColumns(
            $schema,
            [
                'id' => $data->column('id'),
                'name' => new OverflowingColumnStub($data->column('name'), new OffsetOverflow('overflow'), maxRows: 2),
            ],
            4,
        );

        $writer = FloeStreamWriter::create($filesystem->writeTo($path), $schema, new PhpBackend());
        $writer->write($rows);
        $writer->close();

        static::assertSame(
            [Format::FRAME_BATCH, Format::FRAME_BATCH, Format::FRAME_FOOTER],
            FloeStreamReaderContext::frameTypes($filesystem, $path),
        );
        static::assertSame(
            [[1, 2], [3, 4]],
            array_map(
                static fn(Rows $batch) => $batch->reduceToArray('id'),
                iterator_to_array(
                    new FloeFiles($filesystem, new AdaptiveBackend())
                        ->read($path)
                        ->rows(),
                    false,
                ),
            ),
        );
    }

    public function test_a_corrupt_column_fails_on_the_first_encode(): void
    {
        $filesystem = memory_filesystem();
        $schema = schema(str_schema('name'));
        $name = new OverflowingColumnStub(
            array_to_rows([['name' => 'a'], ['name' => 'b']], $schema)->column('name'),
            new InvalidArgumentException('corrupt offsets'),
            maxRows: 0,
        );

        $writer = FloeStreamWriter::create(
            $filesystem->writeTo(path('memory://corrupt.floe')),
            $schema,
            new PhpBackend(),
        );

        try {
            $writer->write(Rows::fromColumns($schema, ['name' => $name], 2));
            static::fail('A corrupt column must fail the write');
        } catch (InvalidArgumentException $e) {
            static::assertSame('corrupt offsets', $e->getMessage());
            static::assertSame(1, $name->encodeCalls);
        }
    }

    public function test_a_single_overflowing_row_rethrows_offset_overflow(): void
    {
        $filesystem = memory_filesystem();
        $schema = schema(str_schema('name'));
        $name = new OverflowingColumnStub(
            array_to_rows([['name' => 'a']], $schema)->column('name'),
            new OffsetOverflow('overflow'),
            maxRows: 0,
        );

        $writer = FloeStreamWriter::create(
            $filesystem->writeTo(path('memory://single.floe')),
            $schema,
            new PhpBackend(),
        );

        $this->expectException(OffsetOverflow::class);
        $this->expectExceptionMessageIsOrContains('overflow (row 0)');

        $writer->write(Rows::fromColumns($schema, ['name' => $name], 1));
    }
}
