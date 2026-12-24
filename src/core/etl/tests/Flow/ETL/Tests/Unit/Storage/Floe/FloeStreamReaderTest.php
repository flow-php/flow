<?php

declare(strict_types=1);

namespace Flow\ETL\Tests\Unit\Storage\Floe;

use Flow\ETL\Storage\Floe\FloeFiles;
use Flow\ETL\Storage\Floe\FloeStreamReader;
use Flow\ETL\Storage\Floe\Format;
use Flow\ETL\Tests\Context\FloeFilesContext;
use Flow\ETL\Tests\Context\FloeStreamReaderContext;
use Flow\ETL\Tests\Double\ClosingSpySourceStream;
use Flow\ETL\Tests\Double\SpyBackend;
use Flow\ETL\Tests\Mother\RowsMother;
use Flow\ETL\Values\Column\AdaptiveBackend;
use Flow\ETL\Values\Column\Frame\FloeException;
use Flow\ETL\Values\Column\Frame\NoopCodec;
use Flow\ETL\Values\Column\PhpBackend;
use Flow\ETL\Values\Rows;
use Flow\Filesystem\Tests\Double\ReadRecordingSourceStream;
use PHPUnit\Framework\Attributes\TestWith;
use PHPUnit\Framework\TestCase;

use function array_column;
use function array_keys;
use function array_map;
use function array_merge;
use function array_slice;
use function array_sum;
use function ceil;
use function count;
use function Flow\ETL\DSL\array_to_rows;
use function Flow\ETL\DSL\int_schema;
use function Flow\ETL\DSL\schema;
use function Flow\ETL\DSL\str_schema;
use function Flow\Filesystem\DSL\memory_filesystem;
use function Flow\Filesystem\DSL\path;
use function implode;
use function iterator_to_array;
use function max;
use function range;
use function str_repeat;
use function strlen;

final class FloeStreamReaderTest extends TestCase
{
    public function test_close_closes_the_source_stream(): void
    {
        $filesystem = memory_filesystem();
        $path = path('memory://close.floe');

        $data = array_to_rows([['id' => 1]], schema(int_schema('id')));
        $writer = new FloeFiles($filesystem, new AdaptiveBackend())->create($path, $data->schema());
        $writer->write($data);
        $writer->close();

        $source = new ClosingSpySourceStream($filesystem->readFrom($path));

        new FloeStreamReader($source, new NoopCodec(), 65_536, new AdaptiveBackend())->close();

        static::assertSame(1, $source->closeCount);
    }

    public function test_a_row_frame_is_an_unknown_frame_type(): void
    {
        $filesystem = memory_filesystem();
        $path = path('memory://row-frame.floe');
        FloeStreamReaderContext::writeFrames(
            $filesystem,
            $path,
            schema(int_schema('id')),
            Format::frame(0x02, "\x01"),
            1,
        );

        $this->expectException(FloeException::class);
        $this->expectExceptionMessageIsOrContains('Floe found unknown frame type 0x02');

        iterator_to_array(
            new FloeFiles($filesystem, new AdaptiveBackend())
                ->read($path)
                ->rows(),
            false,
        );
    }

    public function test_offset_skips_a_whole_batch_frame_and_slices_the_next(): void
    {
        $filesystem = memory_filesystem();
        $path = path('memory://offset.floe');
        FloeStreamReaderContext::writeFrames(
            $filesystem,
            $path,
            schema(int_schema('id')),
            Format::frame(Format::FRAME_BATCH, new PhpBackend()->encodeFrame(RowsMother::ids(1, 3), new NoopCodec()))
                . Format::frame(Format::FRAME_BATCH, new PhpBackend()->encodeFrame(
                    RowsMother::ids(4, 6),
                    new NoopCodec(),
                )),
            6,
        );

        static::assertSame(
            [[['id' => 5], ['id' => 6]]],
            array_map(
                static fn(Rows $batch) => $batch->toArray(),
                iterator_to_array(
                    new FloeFiles($filesystem, new AdaptiveBackend())
                        ->read($path)
                        ->rows(offset: 4),
                    false,
                ),
            ),
        );
    }

    /**
     * @param array<array<array{id: int}>> $expected
     */
    #[TestWith([0, 1, [[['id' => 1]]]])]
    #[TestWith([0, 3, [[['id' => 1], ['id' => 2], ['id' => 3]]]])]
    #[TestWith([0, 4, [[['id' => 1], ['id' => 2], ['id' => 3]], [['id' => 4]]]])]
    #[TestWith([3, null, [[['id' => 4], ['id' => 5], ['id' => 6]]]])]
    public function test_offset_and_limit_across_two_batch_frames(int $offset, ?int $limit, array $expected): void
    {
        $filesystem = memory_filesystem();
        $path = path('memory://window.floe');
        FloeStreamReaderContext::writeFrames(
            $filesystem,
            $path,
            schema(int_schema('id')),
            Format::frame(Format::FRAME_BATCH, new PhpBackend()->encodeFrame(RowsMother::ids(1, 3), new NoopCodec()))
                . Format::frame(Format::FRAME_BATCH, new PhpBackend()->encodeFrame(
                    RowsMother::ids(4, 6),
                    new NoopCodec(),
                )),
            6,
        );

        static::assertSame($expected, array_map(
            static fn(Rows $batch) => $batch->toArray(),
            iterator_to_array(
                new FloeFiles($filesystem, new AdaptiveBackend())
                    ->read($path)
                    ->rows(offset: $offset, limit: $limit),
                false,
            ),
        ));
    }

    public function test_limit_slices_a_batch_frame(): void
    {
        $filesystem = memory_filesystem();
        $path = path('memory://limit.floe');
        FloeStreamReaderContext::writeFrames(
            $filesystem,
            $path,
            schema(int_schema('id')),
            Format::frame(Format::FRAME_BATCH, new PhpBackend()->encodeFrame(RowsMother::ids(1, 5), new NoopCodec())),
            5,
        );

        static::assertSame(
            [[['id' => 1], ['id' => 2]]],
            array_map(
                static fn(Rows $batch) => $batch->toArray(),
                iterator_to_array(
                    new FloeFiles($filesystem, new AdaptiveBackend())
                        ->read($path)
                        ->rows(limit: 2),
                    false,
                ),
            ),
        );
    }

    public function test_batch_size_is_an_upper_bound(): void
    {
        $filesystem = memory_filesystem();
        $one = path('memory://one-frame.floe');
        $two = path('memory://two-frames.floe');
        FloeStreamReaderContext::writeFrames(
            $filesystem,
            $one,
            schema(int_schema('id')),
            Format::frame(Format::FRAME_BATCH, new PhpBackend()->encodeFrame(RowsMother::ids(1, 5), new NoopCodec())),
            5,
        );
        FloeStreamReaderContext::writeFrames(
            $filesystem,
            $two,
            schema(int_schema('id')),
            Format::frame(Format::FRAME_BATCH, new PhpBackend()->encodeFrame(RowsMother::ids(1, 2), new NoopCodec()))
                . Format::frame(Format::FRAME_BATCH, new PhpBackend()->encodeFrame(
                    RowsMother::ids(3, 4),
                    new NoopCodec(),
                )),
            4,
        );

        static::assertSame(
            [2, 2, 1],
            array_map(
                static fn(Rows $batch) => $batch->count(),
                iterator_to_array(
                    new FloeFiles($filesystem, new AdaptiveBackend())
                        ->read($one)
                        ->rows(2),
                    false,
                ),
            ),
        );
        static::assertSame(
            [2, 2],
            array_map(
                static fn(Rows $batch) => $batch->count(),
                iterator_to_array(
                    new FloeFiles($filesystem, new AdaptiveBackend())
                        ->read($two)
                        ->rows(10),
                    false,
                ),
            ),
        );
    }

    public function test_chunked_frames_yield_unique_keys(): void
    {
        $filesystem = memory_filesystem();
        $path = path('memory://keys.floe');
        FloeStreamReaderContext::writeFrames(
            $filesystem,
            $path,
            schema(int_schema('id')),
            Format::frame(Format::FRAME_BATCH, new PhpBackend()->encodeFrame(RowsMother::ids(1, 3), new NoopCodec()))
                . Format::frame(Format::FRAME_BATCH, new PhpBackend()->encodeFrame(
                    RowsMother::ids(4, 6),
                    new NoopCodec(),
                )),
            6,
        );

        static::assertSame(
            [0, 1, 2, 3],
            array_keys(iterator_to_array(
                new FloeFiles($filesystem, new AdaptiveBackend())
                    ->read($path)
                    ->rows(2),
            )),
        );
    }

    public function test_frames_of_a_chunk_or_more_are_read_in_at_most_two_reads_each(): void
    {
        $filesystem = memory_filesystem();
        $path = path('memory://large-frames.floe');
        $frame = new PhpBackend()->encodeFrame(array_to_rows([['s' => str_repeat(
            'x',
            65_536,
        )]], schema(str_schema('s'))), new NoopCodec());
        FloeStreamReaderContext::writeFrames(
            $filesystem,
            $path,
            schema(str_schema('s')),
            str_repeat(Format::frame(Format::FRAME_BATCH, $frame), 20),
            20,
        );
        $source = new ClosingSpySourceStream($filesystem->readFrom($path));
        $reader = new FloeStreamReader($source, new NoopCodec(), 4096, new PhpBackend());
        $reader->footer();
        $source->reads = [];

        $rows = iterator_to_array($reader->rows(1), false);

        static::assertCount(20, $rows);
        static::assertSame(str_repeat('x', 65_536), $rows[19]->toArray()[0]['s']);
        static::assertLessThanOrEqual(41, count($source->reads));
    }

    public function test_small_frames_take_no_more_reads_than_chunks_of_the_file(): void
    {
        $filesystem = memory_filesystem();
        $path = path('memory://small-frames.floe');
        FloeStreamReaderContext::writeFrames(
            $filesystem,
            $path,
            schema(int_schema('id')),
            implode('', array_map(
                static fn(int $id): string => Format::frame(Format::FRAME_BATCH, new PhpBackend()->encodeFrame(
                    RowsMother::ids($id, $id),
                    new NoopCodec(),
                )),
                range(1, 50),
            )),
            50,
        );
        $source = new ClosingSpySourceStream($filesystem->readFrom($path));
        $reader = new FloeStreamReader($source, new NoopCodec(), 256, new PhpBackend());
        $reader->footer();
        $source->reads = [];

        static::assertSame(
            range(1, 50),
            array_merge(...array_map(
                static fn(Rows $batch): array => array_column($batch->toArray(), 'id'),
                iterator_to_array($reader->rows(), false),
            )),
        );
        static::assertLessThanOrEqual(
            (int) ceil(((int) $filesystem->readFrom($path)->size() - Format::HEADER_LENGTH) / 256),
            count($source->reads),
        );
    }

    public function test_a_frame_cut_by_a_block_is_not_requested_twice(): void
    {
        $filesystem = memory_filesystem();
        $path = path('memory://cut-frames.floe');
        $rows = array_to_rows([['s' => str_repeat('x', 40_000)]], schema(str_schema('s')));
        $writer = new FloeFiles($filesystem, new PhpBackend())->create($path, $rows->schema());
        $writer->write($rows);
        $writer->write($rows);
        $writer->close();
        $source = new ReadRecordingSourceStream($filesystem->readFrom($path));
        $reader = new FloeStreamReader($source, new NoopCodec(), 30_000, new PhpBackend());
        $reader->footer();
        $source->reads = [];

        static::assertSame(
            [$rows->toArray(), $rows->toArray()],
            array_map(static fn(Rows $batch): array => $batch->toArray(), iterator_to_array($reader->rows(), false)),
        );
        static::assertSame(
            FloeStreamReaderContext::dataBytes($filesystem, $path),
            array_sum(array_column($source->reads, 0)),
        );
    }

    /**
     * @param int<0, max> $offset
     * @param int<1, max> $limit
     */
    #[TestWith([0, 3, 1])]
    #[TestWith([3, 3, 2])]
    #[TestWith([1, 1, 1])]
    #[TestWith([6, 3, null])]
    public function test_an_offset_and_a_limit_request_nothing_past_their_last_section(
        int $offset,
        int $limit,
        ?int $nextSection,
    ): void {
        $filesystem = memory_filesystem();
        $path = path('memory://sections.floe');

        foreach ([1, 4, 7] as $id) {
            $writer = new FloeFiles($filesystem, new PhpBackend())->append($path, schema(int_schema('id')));
            $writer->write(RowsMother::ids($id, $id + 2));
            $writer->close();
        }

        $source = new ReadRecordingSourceStream($filesystem->readFrom($path));
        $reader = new FloeStreamReader($source, new NoopCodec(), 8 * 1024 * 1024, new PhpBackend());
        $sections = $reader->footer()->sections;
        $source->reads = [];

        static::assertSame(
            range($offset + 1, $offset + $limit),
            array_merge(...array_map(
                static fn(Rows $batch): array => array_column($batch->toArray(), 'id'),
                iterator_to_array($reader->rows(1000, $offset, $limit), false),
            )),
        );
        static::assertLessThanOrEqual(
            $nextSection === null ? (int) $source->size() : $sections[$nextSection]->offset,
            max(array_map(static fn(array $read): int => $read[0] + $read[1], $source->reads)),
        );
    }

    public function test_a_frame_cut_by_a_block_is_decoded_from_its_own_bytes_only(): void
    {
        $filesystem = memory_filesystem();
        $path = path('memory://cut-bodies.floe');
        $schema = schema(str_schema('s'));
        $writer = new FloeFiles($filesystem, new PhpBackend())->create($path, $schema);

        foreach ([300, 500, 700, 900] as $length) {
            $writer->write(array_to_rows([['s' => str_repeat('x', $length)]], $schema));
        }

        $writer->close();
        $backend = new SpyBackend();

        iterator_to_array(
            new FloeStreamReader($filesystem->readFrom($path), new NoopCodec(), 1000, $backend)->rows(),
            false,
        );

        static::assertSame(
            array_map(
                static fn(array $frame): int => strlen($frame[1]),
                array_slice(FloeStreamReaderContext::frames($filesystem, $path), 0, 4),
            ),
            $backend->decodedLengths(),
        );
    }

    /**
     * @param int<0, max> $offset
     * @param null|int<1, max> $limit
     */
    #[TestWith([0, null])]
    #[TestWith([4, null])]
    #[TestWith([0, 100])]
    #[TestWith([4, 100])]
    public function test_a_read_to_the_end_requests_nothing_of_the_footer_frame(int $offset, ?int $limit): void
    {
        $filesystem = memory_filesystem();
        FloeFilesContext::writeSections($filesystem, 'memory://sections.floe', 3, 3);
        $source = new ReadRecordingSourceStream($filesystem->readFrom(path('memory://sections.floe')));
        $reader = new FloeStreamReader($source, new NoopCodec(), 8 * 1024 * 1024, new PhpBackend());
        $reader->footer();
        $source->reads = [];

        static::assertSame(
            range($offset + 1, 9),
            array_merge(...array_map(
                static fn(Rows $batch): array => array_column($batch->toArray(), 'id'),
                iterator_to_array($reader->rows(1000, $offset, $limit), false),
            )),
        );
        static::assertSame(
            Format::HEADER_LENGTH + FloeStreamReaderContext::dataBytes($filesystem, path('memory://sections.floe')),
            max(array_map(static fn(array $read): int => $read[0] + $read[1], $source->reads)),
        );
    }

    public function test_a_chunk_of_one_byte_reads_every_frame(): void
    {
        $filesystem = memory_filesystem();
        $path = path('memory://one-byte.floe');
        FloeStreamReaderContext::writeFrames(
            $filesystem,
            $path,
            schema(int_schema('id')),
            Format::frame(Format::FRAME_BATCH, new PhpBackend()->encodeFrame(RowsMother::ids(1, 3), new NoopCodec()))
                . Format::frame(Format::FRAME_BATCH, new PhpBackend()->encodeFrame(
                    RowsMother::ids(4, 6),
                    new NoopCodec(),
                )),
            6,
        );

        static::assertSame(
            [
                [['id' => 1], ['id' => 2], ['id' => 3]],
                [['id' => 4], ['id' => 5], ['id' => 6]],
                [['id' => 5], ['id' => 6]],
            ],
            array_map(static fn(Rows $batch) => $batch->toArray(), [
                ...iterator_to_array(
                    new FloeStreamReader($filesystem->readFrom($path), new NoopCodec(), 1, new PhpBackend())->rows(),
                    false,
                ),
                ...iterator_to_array(
                    new FloeStreamReader($filesystem->readFrom($path), new NoopCodec(), 1, new PhpBackend())->rows(
                        offset: 4,
                    ),
                    false,
                ),
            ]),
        );
    }

    public function test_a_stream_ending_inside_a_frame_header_is_truncated(): void
    {
        $this->expectExceptionObject(new FloeException('Floe stream is truncated, frame header is incomplete'));

        iterator_to_array(FloeStreamReaderContext::truncatedAt(3)->rows(), false);
    }

    public function test_a_stream_ending_inside_a_frame_body_is_truncated(): void
    {
        $this->expectExceptionObject(new FloeException('Floe stream is truncated, frame body is incomplete'));

        iterator_to_array(FloeStreamReaderContext::truncatedAt(-1)->rows(), false);
    }

    #[TestWith([3, 'Floe stream is truncated, frame header is incomplete'])]
    #[TestWith([-1, 'Floe stream is truncated, frame body is incomplete'])]
    #[TestWith([-1_000_000, 'Floe stream is truncated, frame body is incomplete'])]
    public function test_a_truncated_stream_is_refused_without_a_request_past_its_end(
        int $bytesLeft,
        string $message,
    ): void {
        $source = new ReadRecordingSourceStream(FloeStreamReaderContext::truncatedStreamAt($bytesLeft));

        try {
            iterator_to_array(new FloeStreamReader($source, new NoopCodec(), 65_536, new PhpBackend())->rows(), false);
            static::fail('a truncated stream must be refused');
        } catch (FloeException $e) {
            static::assertSame($message, $e->getMessage());
        }

        static::assertLessThanOrEqual(
            (int) $source->size(),
            max(array_map(static fn(array $read): int => $read[0] + $read[1], $source->reads)),
        );
    }

    /**
     * @param int<0, max> $offset
     * @param int<1, max> $limit
     */
    #[TestWith([0, 6, 6])]
    #[TestWith([0, 100, 9])]
    #[TestWith([1, 5, 6])]
    #[TestWith([1, 100, 9])]
    public function test_a_limit_over_more_than_one_section_is_read_with_one_request(
        int $offset,
        int $limit,
        int $lastId,
    ): void {
        $filesystem = memory_filesystem();
        FloeFilesContext::writeSections($filesystem, 'memory://sections.floe', 3, 3);
        $source = new ReadRecordingSourceStream($filesystem->readFrom(path('memory://sections.floe')));
        $reader = new FloeStreamReader($source, new NoopCodec(), 8 * 1024 * 1024, new PhpBackend());
        $reader->footer();
        $source->reads = [];

        static::assertSame(
            range($offset + 1, $lastId),
            array_merge(...array_map(
                static fn(Rows $batch): array => array_column($batch->toArray(), 'id'),
                iterator_to_array($reader->rows(1000, $offset, $limit), false),
            )),
        );
        static::assertCount(1, $source->reads);
    }

    public function test_the_default_batch_size_is_1000_rows(): void
    {
        $filesystem = memory_filesystem();
        $path = path('memory://default-batch.floe');
        FloeStreamReaderContext::writeFrames(
            $filesystem,
            $path,
            schema(int_schema('id')),
            Format::frame(Format::FRAME_BATCH, new PhpBackend()->encodeFrame(
                RowsMother::ids(1, 1001),
                new NoopCodec(),
            )),
            1001,
        );

        static::assertSame(
            [1000, 1],
            array_map(
                static fn(Rows $batch): int => $batch->count(),
                iterator_to_array(
                    new FloeFiles($filesystem, new PhpBackend())
                        ->read($path)
                        ->rows(),
                    false,
                ),
            ),
        );
    }

    public function test_a_file_smaller_than_a_chunk_is_read_in_one_read_of_its_size(): void
    {
        $filesystem = memory_filesystem();
        $path = path('memory://one-read.floe');
        FloeStreamReaderContext::writeFrames(
            $filesystem,
            $path,
            schema(int_schema('id')),
            Format::frame(Format::FRAME_BATCH, new PhpBackend()->encodeFrame(RowsMother::ids(1, 3), new NoopCodec())),
            3,
        );
        $source = new ClosingSpySourceStream($filesystem->readFrom($path));
        $reader = new FloeStreamReader($source, new NoopCodec(), 65_536, new PhpBackend());
        $reader->footer();
        $source->reads = [];

        iterator_to_array($reader->rows(), false);

        static::assertSame([FloeStreamReaderContext::dataBytes($filesystem, $path)], $source->reads);
    }

    public function test_a_frame_of_exactly_one_chunk_is_read_whole(): void
    {
        $filesystem = memory_filesystem();
        $path = path('memory://exact-chunk.floe');
        $frame = new PhpBackend()->encodeFrame(array_to_rows([['s' => str_repeat(
            'x',
            8192,
        )]], schema(str_schema('s'))), new NoopCodec());
        FloeStreamReaderContext::writeFrames(
            $filesystem,
            $path,
            schema(str_schema('s')),
            Format::frame(Format::FRAME_BATCH, $frame),
            1,
        );
        $source = new ClosingSpySourceStream($filesystem->readFrom($path));
        $reader = new FloeStreamReader($source, new NoopCodec(), strlen($frame), new PhpBackend());
        $reader->footer();
        $source->reads = [];

        iterator_to_array($reader->rows(), false);

        static::assertSame(
            [strlen($frame), FloeStreamReaderContext::dataBytes($filesystem, $path) - strlen($frame)],
            $source->reads,
        );
    }

    public function test_a_frame_of_one_byte_is_read_with_one_byte(): void
    {
        $filesystem = memory_filesystem();
        $path = path('memory://one-byte-frame.floe');
        FloeStreamReaderContext::writeFrames(
            $filesystem,
            $path,
            schema(int_schema('id')),
            Format::frame(Format::FRAME_BATCH, "\x01"),
            1,
        );
        $source = new ClosingSpySourceStream($filesystem->readFrom($path));
        $reader = new FloeStreamReader($source, new NoopCodec(), 1, new PhpBackend());
        $reader->footer();
        $footerReads = count($source->reads);

        try {
            iterator_to_array($reader->rows(), false);
            static::fail('A one byte BATCH frame must be refused');
        } catch (FloeException $e) {
            static::assertSame('Floe BATCH frame is truncated, its directory is incomplete', $e->getMessage());
        }

        static::assertSame([Format::FRAME_HEADER_LENGTH, 1], array_slice($source->reads, $footerReads));
    }

    public function test_a_batch_frame_of_zero_rows_is_skipped(): void
    {
        $filesystem = memory_filesystem();
        $path = path('memory://zero-rows.floe');
        FloeStreamReaderContext::writeFrames(
            $filesystem,
            $path,
            schema(int_schema('id')),
            Format::frame(Format::FRAME_BATCH, "\x00\x00\x00\x00")
                . Format::frame(Format::FRAME_BATCH, new PhpBackend()->encodeFrame(
                    RowsMother::ids(1, 2),
                    new NoopCodec(),
                )),
            2,
        );

        static::assertSame(
            [[['id' => 1], ['id' => 2]]],
            array_map(
                static fn(Rows $batch) => $batch->toArray(),
                iterator_to_array(
                    new FloeFiles($filesystem, new PhpBackend())
                        ->read($path)
                        ->rows(),
                    false,
                ),
            ),
        );
    }

    public function test_a_batch_frame_of_zero_rows_after_an_offset_is_skipped(): void
    {
        $filesystem = memory_filesystem();
        $path = path('memory://zero-rows-offset.floe');
        FloeStreamReaderContext::writeFrames(
            $filesystem,
            $path,
            schema(int_schema('id')),
            Format::frame(Format::FRAME_BATCH, new PhpBackend()->encodeFrame(RowsMother::ids(1, 3), new NoopCodec()))
                . Format::frame(Format::FRAME_BATCH, "\x00\x00\x00\x00")
                . Format::frame(Format::FRAME_BATCH, new PhpBackend()->encodeFrame(
                    RowsMother::ids(4, 5),
                    new NoopCodec(),
                )),
            5,
        );

        static::assertSame(
            [[['id' => 2], ['id' => 3]], [['id' => 4], ['id' => 5]]],
            array_map(
                static fn(Rows $batch) => $batch->toArray(),
                iterator_to_array(
                    new FloeFiles($filesystem, new PhpBackend())
                        ->read($path)
                        ->rows(offset: 1),
                    false,
                ),
            ),
        );
    }

    public function test_an_offset_at_the_row_count_reads_no_frame(): void
    {
        $filesystem = memory_filesystem();
        $path = path('memory://offset-at-end.floe');
        FloeStreamReaderContext::writeFrames(
            $filesystem,
            $path,
            schema(int_schema('id')),
            Format::frame(Format::FRAME_BATCH, new PhpBackend()->encodeFrame(RowsMother::ids(1, 3), new NoopCodec())),
            3,
        );
        $source = new ClosingSpySourceStream($filesystem->readFrom($path));
        $reader = new FloeStreamReader($source, new NoopCodec(), 65_536, new PhpBackend());
        $reader->footer();
        $footerReads = count($source->reads);

        static::assertSame([], iterator_to_array($reader->rows(offset: 3), false));
        static::assertCount($footerReads, $source->reads);
    }
}
