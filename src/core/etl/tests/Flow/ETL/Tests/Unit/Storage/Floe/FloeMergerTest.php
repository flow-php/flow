<?php

declare(strict_types=1);

namespace Flow\ETL\Tests\Unit\Storage\Floe;

use DateTimeImmutable;
use DateTimeZone;
use Flow\ETL\Storage\Floe\Exception\IncompatibleSchemaException;
use Flow\ETL\Storage\Floe\FloeFiles;
use Flow\ETL\Storage\Floe\FloeMerger;
use Flow\ETL\Storage\Floe\Format;
use Flow\ETL\Tests\Context\FloeStreamReaderContext;
use Flow\ETL\Tests\Double\CodecStub;
use Flow\ETL\Tests\Double\CountingFilesystem;
use Flow\ETL\Tests\Double\RecordingFilesystem;
use Flow\ETL\Tests\Double\UnsizedStreamFilesystem;
use Flow\ETL\Values\Column\AdaptiveBackend;
use Flow\ETL\Values\Column\Frame\FloeException;
use Flow\ETL\Values\Schema\Metadata;
use PHPUnit\Framework\TestCase;

use function array_column;
use function array_slice;
use function chr;
use function Flow\ETL\DSL\array_to_rows;
use function Flow\ETL\DSL\datetime_schema;
use function Flow\ETL\DSL\int_schema;
use function Flow\ETL\DSL\rows;
use function Flow\ETL\DSL\schema;
use function Flow\ETL\DSL\str_schema;
use function Flow\Filesystem\DSL\memory_filesystem;
use function Flow\Filesystem\DSL\path;
use function Flow\Types\DSL\type_datetime;
use function pack;
use function str_repeat;

final class FloeMergerTest extends TestCase
{
    public function test_compact_reads_identically_to_splice(): void
    {
        $fs = memory_filesystem();
        FloeStreamReaderContext::write(
            $fs,
            path('memory://a.floe'),
            array_to_rows([['id' => 1], ['id' => 2]], schema(int_schema('id'))),
        );
        FloeStreamReaderContext::write(
            $fs,
            path('memory://b.floe'),
            array_to_rows([['id' => 3]], schema(int_schema('id'))),
        );

        new FloeMerger($fs, new AdaptiveBackend())->merge([
            path('memory://a.floe'),
            path('memory://b.floe'),
        ], path('memory://splice.floe'));
        new FloeMerger($fs, new AdaptiveBackend())->merge(
            [path('memory://a.floe'), path('memory://b.floe')],
            path('memory://compact.floe'),
            compact: true,
        );

        static::assertEquals(
            FloeStreamReaderContext::readAll($fs, path('memory://splice.floe')),
            FloeStreamReaderContext::readAll($fs, path('memory://compact.floe')),
        );
    }

    public function test_compact_coalesces_same_schema_sources_into_one_section(): void
    {
        $fs = memory_filesystem();
        FloeStreamReaderContext::write(
            $fs,
            path('memory://a.floe'),
            array_to_rows([['id' => 1]], schema(int_schema('id'))),
        );
        FloeStreamReaderContext::write(
            $fs,
            path('memory://b.floe'),
            array_to_rows([['id' => 2]], schema(int_schema('id'))),
        );

        new FloeMerger($fs, new AdaptiveBackend())->merge(
            [path('memory://a.floe'), path('memory://b.floe')],
            path('memory://compact.floe'),
            compact: true,
        );

        static::assertCount(
            1,
            new FloeFiles($fs, new AdaptiveBackend())->read(path('memory://compact.floe'))->footer()->sections,
        );
    }

    public function test_merge_of_same_columns_in_different_order_re_encodes_instead_of_splicing(): void
    {
        $fs = memory_filesystem();
        FloeStreamReaderContext::write(
            $fs,
            path('memory://a.floe'),
            array_to_rows([['a' => 1, 'b' => 100]], schema(int_schema('a'), int_schema('b'))),
        );
        FloeStreamReaderContext::write(
            $fs,
            path('memory://b.floe'),
            array_to_rows([['b' => 200, 'a' => 2]], schema(int_schema('b'), int_schema('a'))),
        );

        new FloeMerger($fs, new AdaptiveBackend())->merge([
            path('memory://a.floe'),
            path('memory://b.floe'),
        ], path('memory://out.floe'));

        static::assertSame(
            [
                ['a' => 1, 'b' => 100],
                ['a' => 2, 'b' => 200],
            ],
            FloeStreamReaderContext::readAll($fs, path('memory://out.floe'))->toArray(),
        );
        // the compact path coalesces sources into one section - splicing would keep one per source
        static::assertCount(
            1,
            new FloeFiles($fs, new AdaptiveBackend())->read(path('memory://out.floe'))->footer()->sections,
        );
    }

    public function test_merge_of_same_columns_in_different_order_with_mixed_types_round_trips(): void
    {
        $fs = memory_filesystem();
        FloeStreamReaderContext::write(
            $fs,
            path('memory://a.floe'),
            array_to_rows([['a' => 1, 'b' => 'one']], schema(int_schema('a'), str_schema('b'))),
        );
        FloeStreamReaderContext::write(
            $fs,
            path('memory://b.floe'),
            array_to_rows([['b' => 'two', 'a' => 2]], schema(str_schema('b'), int_schema('a'))),
        );

        new FloeMerger($fs, new AdaptiveBackend())->merge([
            path('memory://a.floe'),
            path('memory://b.floe'),
        ], path('memory://out.floe'));

        static::assertSame(
            [
                ['a' => 1, 'b' => 'one'],
                ['a' => 2, 'b' => 'two'],
            ],
            FloeStreamReaderContext::readAll($fs, path('memory://out.floe'))->toArray(),
        );
    }

    public function test_empty_source_contributes_no_rows(): void
    {
        $fs = memory_filesystem();
        FloeStreamReaderContext::write(
            $fs,
            path('memory://a.floe'),
            array_to_rows([['id' => 1]], schema(int_schema('id'))),
        );
        FloeStreamReaderContext::write($fs, path('memory://empty.floe'), rows(schema()));
        FloeStreamReaderContext::write(
            $fs,
            path('memory://b.floe'),
            array_to_rows([['id' => 2]], schema(int_schema('id'))),
        );

        new FloeMerger($fs, new AdaptiveBackend())->merge([
            path('memory://a.floe'),
            path('memory://empty.floe'),
            path('memory://b.floe'),
        ], path('memory://out.floe'));

        static::assertEquals(
            array_to_rows([['id' => 1], ['id' => 2]], schema(int_schema('id'))),
            FloeStreamReaderContext::readAll($fs, path('memory://out.floe')),
        );
    }

    public function test_empty_sources_list_throws(): void
    {
        $this->expectException(FloeException::class);
        $this->expectExceptionMessageIsOrContains('at least one source');

        new FloeMerger(memory_filesystem(), new AdaptiveBackend())->merge([], path('memory://out.floe'));
    }

    public function test_merging_a_source_that_adds_a_non_nullable_column_throws(): void
    {
        $fs = memory_filesystem();
        FloeStreamReaderContext::write(
            $fs,
            path('memory://a.floe'),
            array_to_rows([['id' => 1]], schema(int_schema('id'))),
        );
        FloeStreamReaderContext::write(
            $fs,
            path('memory://b.floe'),
            array_to_rows([['id' => 2, 'email' => 'x@y']], schema(int_schema('id'), str_schema('email'))),
        );

        // "email" is non-nullable in B but absent from A - padding A's rows with null would
        // violate its required contract, so the merge is rejected rather than silently widened.
        $this->expectException(IncompatibleSchemaException::class);
        $this->expectExceptionMessageIsOrContains('Floe merge cannot reconcile the schema of');

        new FloeMerger($fs, new AdaptiveBackend())->merge([
            path('memory://a.floe'),
            path('memory://b.floe'),
        ], path('memory://out.floe'));
    }

    public function test_merging_a_source_that_drops_a_non_nullable_column_throws(): void
    {
        $fs = memory_filesystem();
        FloeStreamReaderContext::write(
            $fs,
            path('memory://a.floe'),
            array_to_rows([['id' => 1, 'email' => 'x@y']], schema(int_schema('id'), str_schema('email'))),
        );
        FloeStreamReaderContext::write(
            $fs,
            path('memory://b.floe'),
            array_to_rows([['id' => 2]], schema(int_schema('id'))),
        );

        $this->expectException(IncompatibleSchemaException::class);
        $this->expectExceptionMessageIsOrContains('Floe merge cannot reconcile the schema of');

        new FloeMerger($fs, new AdaptiveBackend())->merge([
            path('memory://a.floe'),
            path('memory://b.floe'),
        ], path('memory://out.floe'));
    }

    public function test_merging_sources_with_a_nullable_column_pads_missing_rows(): void
    {
        $fs = memory_filesystem();
        FloeStreamReaderContext::write(
            $fs,
            path('memory://a.floe'),
            array_to_rows(
                [['id' => 1, 'email' => null]],
                schema(int_schema('id'), str_schema('email', nullable: true)),
            ),
        );
        FloeStreamReaderContext::write(
            $fs,
            path('memory://b.floe'),
            array_to_rows([['id' => 2]], schema(int_schema('id'))),
        );

        new FloeMerger($fs, new AdaptiveBackend())->merge([
            path('memory://a.floe'),
            path('memory://b.floe'),
        ], path('memory://out.floe'));

        // "email" is nullable in A, so B's rows are legitimately padded with null on read-back.
        FloeStreamReaderContext::write(
            $fs,
            path('memory://reference.floe'),
            array_to_rows(
                [['id' => 1, 'email' => null], ['id' => 2]],
                schema(int_schema('id'), str_schema('email', nullable: true)),
            ),
        );

        static::assertEquals(
            FloeStreamReaderContext::readAll($fs, path('memory://reference.floe')),
            FloeStreamReaderContext::readAll($fs, path('memory://out.floe')),
        );
    }

    public function test_metadata_is_merged_with_new_keys_winning(): void
    {
        $fs = memory_filesystem();
        FloeStreamReaderContext::write(
            $fs,
            path('memory://a.floe'),
            array_to_rows([['id' => 1]], schema(int_schema('id'))),
            [
                'a' => '1',
                'shared' => 'from-a',
            ],
        );
        FloeStreamReaderContext::write(
            $fs,
            path('memory://b.floe'),
            array_to_rows([['id' => 2]], schema(int_schema('id'))),
            [
                'b' => '2',
                'shared' => 'from-b',
            ],
        );

        new FloeMerger($fs, new AdaptiveBackend())->merge(
            [path('memory://a.floe'), path('memory://b.floe')],
            path('memory://out.floe'),
            metadata: Metadata::fromArray(['shared' => 'override']),
        );

        static::assertSame(
            ['a' => '1', 'b' => '2', 'shared' => 'override'],
            new FloeFiles($fs, new AdaptiveBackend())
                ->read(path('memory://out.floe'))
                ->metadata()
                ->normalize(),
        );
    }

    public function test_missing_source_throws(): void
    {
        $this->expectException(FloeException::class);
        $this->expectExceptionMessageIsOrContains('does not exist');

        new FloeMerger(memory_filesystem(), new AdaptiveBackend())->merge([path(
            'memory://missing.floe',
        )], path('memory://out.floe'));
    }

    public function test_offset_read_after_merge_seeks_across_sources(): void
    {
        $fs = memory_filesystem();
        FloeStreamReaderContext::write(
            $fs,
            path('memory://a.floe'),
            array_to_rows([['id' => 1], ['id' => 2]], schema(int_schema('id'))),
        );
        FloeStreamReaderContext::write(
            $fs,
            path('memory://b.floe'),
            array_to_rows([['id' => 3], ['id' => 4]], schema(int_schema('id'))),
        );

        new FloeMerger($fs, new AdaptiveBackend())->merge([
            path('memory://a.floe'),
            path('memory://b.floe'),
        ], path('memory://out.floe'));

        $read = [];

        foreach (new FloeFiles($fs, new AdaptiveBackend())
            ->read(path('memory://out.floe'))
            ->rows(batchSize: 100, offset: 3) as $batch) {
            $read = [...$read, ...$batch->column('id')->values()];
        }

        static::assertSame([4], $read);
    }

    public function test_single_source_is_a_copy(): void
    {
        $fs = memory_filesystem();
        $value = array_to_rows([['id' => 1], ['id' => 2]], schema(int_schema('id')));
        FloeStreamReaderContext::write($fs, path('memory://a.floe'), $value);

        new FloeMerger($fs, new AdaptiveBackend())->merge([path('memory://a.floe')], path('memory://out.floe'));

        static::assertEquals($value, FloeStreamReaderContext::readAll($fs, path('memory://out.floe')));
    }

    public function test_splices_three_files(): void
    {
        $fs = memory_filesystem();
        FloeStreamReaderContext::write(
            $fs,
            path('memory://a.floe'),
            array_to_rows([['id' => 1]], schema(int_schema('id'))),
        );
        FloeStreamReaderContext::write(
            $fs,
            path('memory://b.floe'),
            array_to_rows([['id' => 2]], schema(int_schema('id'))),
        );
        FloeStreamReaderContext::write(
            $fs,
            path('memory://c.floe'),
            array_to_rows([['id' => 3]], schema(int_schema('id'))),
        );

        new FloeMerger($fs, new AdaptiveBackend())->merge([
            path('memory://a.floe'),
            path('memory://b.floe'),
            path('memory://c.floe'),
        ], path('memory://out.floe'));

        static::assertEquals(
            array_to_rows([['id' => 1], ['id' => 2], ['id' => 3]], schema(int_schema('id'))),
            FloeStreamReaderContext::readAll($fs, path('memory://out.floe')),
        );
    }

    public function test_a_splice_keeps_every_section_and_counts_every_row_and_byte(): void
    {
        $fs = memory_filesystem();
        FloeStreamReaderContext::write(
            $fs,
            path('memory://a.floe'),
            array_to_rows([['id' => 1], ['id' => 2]], schema(int_schema('id'))),
        );
        FloeStreamReaderContext::write(
            $fs,
            path('memory://b.floe'),
            array_to_rows([['id' => 3], ['id' => 4]], schema(int_schema('id'))),
        );

        new FloeMerger($fs, new AdaptiveBackend())->merge([
            path('memory://a.floe'),
            path('memory://b.floe'),
        ], path('memory://spliced.floe'));

        $footer = new FloeFiles($fs, new AdaptiveBackend())
            ->read(path('memory://spliced.floe'))
            ->footer();

        static::assertCount(2, $footer->sections);
        static::assertSame(4, $footer->statistics->rows);
        static::assertSame(
            ($fs->status(path('memory://spliced.floe'))->size ?? 0) - Format::HEADER_LENGTH
                - Format::FRAME_HEADER_LENGTH
                - strlen($footer->toJson())
            - Format::TRAILER_LENGTH,
            $footer->statistics->byteSize,
        );
    }

    public function test_splices_two_files_with_the_same_schema(): void
    {
        $fs = memory_filesystem();
        FloeStreamReaderContext::write(
            $fs,
            path('memory://a.floe'),
            array_to_rows([['id' => 1], ['id' => 2]], schema(int_schema('id'))),
        );
        FloeStreamReaderContext::write(
            $fs,
            path('memory://b.floe'),
            array_to_rows([['id' => 3], ['id' => 4]], schema(int_schema('id'))),
        );

        new FloeMerger($fs, new AdaptiveBackend())->merge([
            path('memory://a.floe'),
            path('memory://b.floe'),
        ], path('memory://out.floe'));

        static::assertEquals(
            array_to_rows([['id' => 1], ['id' => 2], ['id' => 3], ['id' => 4]], schema(int_schema('id'))),
            FloeStreamReaderContext::readAll($fs, path('memory://out.floe')),
        );
    }

    public function test_type_conflict_throws(): void
    {
        $fs = memory_filesystem();
        FloeStreamReaderContext::write(
            $fs,
            path('memory://a.floe'),
            array_to_rows([['id' => 1]], schema(int_schema('id'))),
        );
        FloeStreamReaderContext::write(
            $fs,
            path('memory://b.floe'),
            array_to_rows([['id' => 'x']], schema(str_schema('id'))),
        );

        $this->expectException(IncompatibleSchemaException::class);
        $this->expectExceptionMessageIsOrContains('Floe merge cannot reconcile the schema of');

        new FloeMerger($fs, new AdaptiveBackend())->merge([
            path('memory://a.floe'),
            path('memory://b.floe'),
        ], path('memory://out.floe'));
    }

    public function test_unsized_source_throws(): void
    {
        $fs = memory_filesystem();
        FloeStreamReaderContext::write(
            $fs,
            path('memory://a.floe'),
            array_to_rows([['id' => 1]], schema(int_schema('id'))),
        );

        $this->expectException(FloeException::class);
        $this->expectExceptionMessageIsOrContains('does not report its size');

        new FloeMerger(new UnsizedStreamFilesystem($fs), new AdaptiveBackend())->merge([path(
            'memory://a.floe',
        )], path('memory://out.floe'));
    }

    public function test_source_smaller_than_header_and_trailer_throws(): void
    {
        $fs = memory_filesystem();
        $fs
            ->writeTo(path('memory://tiny.floe'))
            ->append('FLOE' . chr(Format::VERSION) . "\x00")
            ->close();

        $this->expectException(FloeException::class);
        $this->expectExceptionMessageIsOrContains('too small');

        new FloeMerger($fs, new AdaptiveBackend())->merge([path('memory://tiny.floe')], path('memory://out.floe'));
    }

    public function test_non_noop_codec_source_throws(): void
    {
        $fs = memory_filesystem();
        $fs
            ->writeTo(path('memory://codec.floe'))
            ->append('FLOE' . chr(Format::VERSION) . "\x05" . str_repeat("\0", 10))
            ->close();

        $this->expectException(FloeException::class);
        $this->expectExceptionMessageIsOrContains('written with codec 0x05');

        new FloeMerger($fs, new AdaptiveBackend())->merge([path('memory://codec.floe')], path('memory://out.floe'));
    }

    public function test_source_with_footer_larger_than_file_throws(): void
    {
        $fs = memory_filesystem();
        $fs
            ->writeTo(path('memory://torn.floe'))
            ->append('FLOE' . chr(Format::VERSION) . "\x00" . pack('V', 1_000_000) . 'FLOE')
            ->close();

        $this->expectException(FloeException::class);
        $this->expectExceptionMessageIsOrContains('footer does not fit');

        new FloeMerger($fs, new AdaptiveBackend())->merge([path('memory://torn.floe')], path('memory://out.floe'));
    }

    public function test_merge_of_different_datetime_zones_widens_to_utc(): void
    {
        $fs = memory_filesystem();
        $warsaw = new DateTimeImmutable('2026-01-02 03:04:05', new DateTimeZone('Europe/Warsaw'));
        $utc = new DateTimeImmutable('2026-01-02 03:04:05', new DateTimeZone('UTC'));
        FloeStreamReaderContext::write(
            $fs,
            path('memory://warsaw.floe'),
            array_to_rows([['at' => $warsaw]], schema(datetime_schema('at', zone: 'Europe/Warsaw'))),
        );
        FloeStreamReaderContext::write(
            $fs,
            path('memory://utc.floe'),
            array_to_rows([['at' => $utc]], schema(datetime_schema('at'))),
        );

        new FloeMerger($fs, new AdaptiveBackend())->merge([
            path('memory://warsaw.floe'),
            path('memory://utc.floe'),
        ], path('memory://merged.floe'));

        $merged = FloeStreamReaderContext::readAll($fs, path('memory://merged.floe'));

        static::assertSame(
            'datetime',
            FloeStreamReaderContext::footer($fs, path('memory://merged.floe'))->schema()->get('at')->type()->toString(),
        );
        static::assertSame([$warsaw->getTimestamp(), $utc->getTimestamp()], [
            type_datetime()->assert($merged->column('at')->value(0))->getTimestamp(),
            type_datetime()->assert($merged->column('at')->value(1))->getTimestamp(),
        ]);
    }

    public function test_a_codec_other_than_noop_is_refused_at_construction(): void
    {
        $this->expectExceptionObject(new FloeException('Floe supports only the no-op codec, got codec 0x05'));

        new FloeMerger(memory_filesystem(), new AdaptiveBackend(), new CodecStub(0x05));
    }

    public function test_splice_and_compact_close_every_source_stream(): void
    {
        $fs = new CountingFilesystem(memory_filesystem());
        FloeStreamReaderContext::write(
            $fs,
            path('memory://a.floe'),
            array_to_rows([['id' => 1]], schema(int_schema('id'))),
        );
        FloeStreamReaderContext::write(
            $fs,
            path('memory://b.floe'),
            array_to_rows([['id' => 2]], schema(int_schema('id'))),
        );

        new FloeMerger($fs, new AdaptiveBackend())->merge([
            path('memory://a.floe'),
            path('memory://b.floe'),
        ], path('memory://splice.floe'));
        new FloeMerger($fs, new AdaptiveBackend())->merge(
            [path('memory://a.floe'), path('memory://b.floe')],
            path('memory://compact.floe'),
            compact: true,
        );

        static::assertSame(8, $fs->readFromCalls);
        static::assertSame(8, $fs->closedStreams());
    }

    public function test_compact_closes_a_source_whose_rows_fail(): void
    {
        $memory = memory_filesystem();
        FloeStreamReaderContext::writeFrames(
            $memory,
            path('memory://broken.floe'),
            schema(int_schema('id')),
            Format::frame(0x02, "\x01"),
            1,
        );
        $fs = new CountingFilesystem($memory);

        try {
            new FloeMerger($fs, new AdaptiveBackend())->merge(
                [path('memory://broken.floe')],
                path('memory://out.floe'),
                compact: true,
            );
            static::fail('A source with an unknown frame type must fail the merge');
        } catch (FloeException $e) {
            static::assertSame('Floe found unknown frame type 0x02', $e->getMessage());
        }

        static::assertSame(2, $fs->readFromCalls);
        static::assertSame(2, $fs->closedStreams());
    }

    public function test_splice_closes_the_destination(): void
    {
        $memory = memory_filesystem();
        FloeStreamReaderContext::write(
            $memory,
            path('memory://a.floe'),
            array_to_rows([['id' => 1]], schema(int_schema('id'))),
        );
        $fs = new RecordingFilesystem($memory);

        new FloeMerger($fs, new AdaptiveBackend())->merge([path('memory://a.floe')], path('memory://out.floe'));

        static::assertSame(['close'], array_slice($fs->calls, -1));
    }

    public function test_compact_keeps_the_metadata_of_every_source(): void
    {
        $fs = memory_filesystem();
        FloeStreamReaderContext::write(
            $fs,
            path('memory://a.floe'),
            array_to_rows([['id' => 1]], schema(int_schema('id'))),
            ['a' => '1'],
        );
        FloeStreamReaderContext::write(
            $fs,
            path('memory://b.floe'),
            array_to_rows([['id' => 2]], schema(int_schema('id'))),
            ['b' => '2'],
        );

        new FloeMerger($fs, new AdaptiveBackend())->merge(
            [path('memory://a.floe'), path('memory://b.floe')],
            path('memory://out.floe'),
            compact: true,
        );

        static::assertSame(
            ['a' => '1', 'b' => '2'],
            new FloeFiles($fs, new AdaptiveBackend())
                ->read(path('memory://out.floe'))
                ->metadata()
                ->normalize(),
        );
    }

    public function test_an_empty_source_does_not_hide_a_column_order_mismatch_behind_it(): void
    {
        $fs = memory_filesystem();
        FloeStreamReaderContext::write($fs, path('memory://empty.floe'), rows(schema()));
        FloeStreamReaderContext::write(
            $fs,
            path('memory://a.floe'),
            array_to_rows([['a' => 1, 'b' => 100]], schema(int_schema('a'), int_schema('b'))),
        );
        FloeStreamReaderContext::write(
            $fs,
            path('memory://b.floe'),
            array_to_rows([['b' => 200, 'a' => 2]], schema(int_schema('b'), int_schema('a'))),
        );

        new FloeMerger($fs, new AdaptiveBackend())->merge([
            path('memory://empty.floe'),
            path('memory://a.floe'),
            path('memory://b.floe'),
        ], path('memory://out.floe'));

        static::assertCount(
            1,
            new FloeFiles($fs, new AdaptiveBackend())->read(path('memory://out.floe'))->footer()->sections,
        );
    }

    public function test_splice_does_not_open_an_empty_source_for_copying(): void
    {
        $fs = new CountingFilesystem(memory_filesystem());
        FloeStreamReaderContext::write($fs, path('memory://empty.floe'), rows(schema()));
        FloeStreamReaderContext::write(
            $fs,
            path('memory://a.floe'),
            array_to_rows([['id' => 1]], schema(int_schema('id'))),
        );

        new FloeMerger($fs, new AdaptiveBackend())->merge([
            path('memory://empty.floe'),
            path('memory://a.floe'),
        ], path('memory://out.floe'));

        static::assertSame(3, $fs->readFromCalls);
    }

    public function test_splice_of_empty_sources_only_writes_an_empty_file(): void
    {
        $fs = memory_filesystem();
        FloeStreamReaderContext::write($fs, path('memory://empty.floe'), rows(schema()));

        new FloeMerger($fs, new AdaptiveBackend())->merge([path('memory://empty.floe')], path('memory://out.floe'));

        static::assertSame(0, FloeStreamReaderContext::footer($fs, path('memory://out.floe'))->statistics->rows);
        static::assertSame([], FloeStreamReaderContext::footer($fs, path('memory://out.floe'))->sections);
    }

    public function test_splice_copies_a_source_larger_than_one_copy_chunk(): void
    {
        $fs = memory_filesystem();
        $large = array_to_rows([
            ['s' => str_repeat('x', 70_000)],
            ['s' => str_repeat('y', 70_000)],
        ], schema(str_schema('s')));
        FloeStreamReaderContext::write($fs, path('memory://large.floe'), $large);
        FloeStreamReaderContext::write(
            $fs,
            path('memory://small.floe'),
            array_to_rows([['s' => 'z']], schema(str_schema('s'))),
        );

        new FloeMerger($fs, new AdaptiveBackend())->merge([
            path('memory://large.floe'),
            path('memory://small.floe'),
        ], path('memory://out.floe'));

        static::assertSame(
            FloeStreamReaderContext::dataBytes($fs, path('memory://large.floe'))
            + FloeStreamReaderContext::dataBytes($fs, path('memory://small.floe')),
            FloeStreamReaderContext::dataBytes($fs, path('memory://out.floe')),
        );
        static::assertSame(
            [str_repeat('x', 70_000), str_repeat('y', 70_000), 'z'],
            array_column(FloeStreamReaderContext::readAll($fs, path('memory://out.floe'))->toArray(), 's'),
        );
    }
}
