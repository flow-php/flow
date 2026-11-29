<?php

declare(strict_types=1);

namespace Flow\ETL\Tests\Unit\Storage\Floe;

use Flow\ETL\Storage\Floe\Format;
use Flow\ETL\Storage\Floe\FrameWriter;
use Flow\ETL\Tests\Double\RecordingFilesystem;
use Flow\Filesystem\Stream\StringDestinationStream;
use PHPUnit\Framework\TestCase;

use function chr;
use function Flow\Filesystem\DSL\memory_filesystem;
use function Flow\Filesystem\DSL\path;
use function pack;
use function str_repeat;
use function strlen;

final class FrameWriterTest extends TestCase
{
    public function test_header_emits_magic_version_and_codec(): void
    {
        $sink = new StringDestinationStream(path('memory://frame.floe'));
        $writer = new FrameWriter($sink, 0x00);

        $writer->header();
        $writer->flush();

        static::assertSame(Format::header(0x00), $sink->content());
        static::assertSame(Format::HEADER_LENGTH, $writer->position());
    }

    public function test_frame_is_type_length_prefixed_body(): void
    {
        $sink = new StringDestinationStream(path('memory://frame.floe'));
        $writer = new FrameWriter($sink, 0x00);

        $writer->frame(Format::FRAME_BATCH, 'abc');
        $writer->flush();

        static::assertSame(chr(Format::FRAME_BATCH) . pack('V', 3) . 'abc', $sink->content());
        static::assertSame(Format::FRAME_HEADER_LENGTH + 3, $writer->position());
    }

    public function test_a_body_past_the_buffer_is_written_with_the_bytes_a_buffered_frame_has(): void
    {
        $sink = new StringDestinationStream(path('memory://frame.floe'));
        $writer = new FrameWriter($sink, 0x00, bufferSize: 8);

        $writer->frame(Format::FRAME_BATCH, 'ab');
        $writer->frame(Format::FRAME_BATCH, str_repeat('x', 20));
        $writer->flush();

        static::assertSame(
            Format::frame(Format::FRAME_BATCH, 'ab') . Format::frame(Format::FRAME_BATCH, str_repeat('x', 20)),
            $sink->content(),
        );
        static::assertSame((2 * Format::FRAME_HEADER_LENGTH) + 22, $writer->position());
    }

    public function test_footer_appends_trailer_and_flushes(): void
    {
        $sink = new StringDestinationStream(path('memory://frame.floe'));

        (new FrameWriter($sink, 0x00))->footer('{"v":1}');

        static::assertSame(
            Format::frame(Format::FRAME_FOOTER, '{"v":1}' . Format::trailer(strlen('{"v":1}'))),
            $sink->content(),
        );
    }

    public function test_raw_appends_bytes_verbatim_and_advances_position(): void
    {
        $sink = new StringDestinationStream(path('memory://frame.floe'));
        $writer = new FrameWriter($sink, 0x00);

        $writer->raw('already-framed-bytes');
        $writer->flush();

        static::assertSame('already-framed-bytes', $sink->content());
        static::assertSame(strlen('already-framed-bytes'), $writer->position());
    }

    public function test_start_position_seeds_the_logical_position(): void
    {
        $writer = new FrameWriter(new StringDestinationStream(path('memory://frame.floe')), 0x00, startPosition: 128);

        static::assertSame(128, $writer->position());

        $writer->frame(Format::FRAME_BATCH, 'x');

        static::assertSame(128 + Format::FRAME_HEADER_LENGTH + 1, $writer->position());
    }

    public function test_buffer_flushes_when_it_reaches_buffer_size(): void
    {
        $sink = new StringDestinationStream(path('memory://frame.floe'));
        $writer = new FrameWriter($sink, 0x00, bufferSize: 8);

        $writer->raw('1234');
        static::assertSame('', $sink->content());

        $writer->raw('5678');
        static::assertSame('12345678', $sink->content());
    }

    public function test_close_flushes_pending_bytes(): void
    {
        $sink = new StringDestinationStream(path('memory://frame.floe'));
        $writer = new FrameWriter($sink, 0x00);

        $writer->frame(Format::FRAME_BATCH, 'pending');
        $writer->close();

        static::assertSame(chr(Format::FRAME_BATCH) . pack('V', 7) . 'pending', $sink->content());
    }

    public function test_the_default_buffer_writes_a_body_of_64_kib_straight_to_the_stream(): void
    {
        $filesystem = new RecordingFilesystem(memory_filesystem());
        $writer = new FrameWriter($filesystem->writeTo(path('memory://frame.floe')), 0x00);

        $writer->frame(Format::FRAME_BATCH, str_repeat('x', 65_535));
        $writer->frame(Format::FRAME_BATCH, str_repeat('x', 65_536));

        static::assertSame(['writeTo', 'append', 'append', 'append'], $filesystem->calls);
    }

    public function test_a_body_of_exactly_the_buffer_size_bypasses_the_buffer(): void
    {
        $filesystem = new RecordingFilesystem(memory_filesystem());
        $writer = new FrameWriter($filesystem->writeTo(path('memory://frame.floe')), 0x00, bufferSize: 8);

        $writer->frame(Format::FRAME_BATCH, str_repeat('x', 8));

        static::assertSame(['writeTo', 'append', 'append'], $filesystem->calls);
    }

    public function test_a_buffered_frame_that_fills_the_buffer_is_flushed(): void
    {
        $filesystem = new RecordingFilesystem(memory_filesystem());
        $writer = new FrameWriter($filesystem->writeTo(path('memory://frame.floe')), 0x00, bufferSize: 8);

        $writer->frame(Format::FRAME_BATCH, 'abcd');

        static::assertSame(['writeTo', 'append'], $filesystem->calls);
    }

    public function test_the_header_moves_a_resumed_position_forward(): void
    {
        $writer = new FrameWriter(new StringDestinationStream(path('memory://frame.floe')), 0x00, startPosition: 10);

        $writer->header();

        static::assertSame(10 + Format::HEADER_LENGTH, $writer->position());
    }

    public function test_close_closes_the_stream(): void
    {
        $filesystem = new RecordingFilesystem(memory_filesystem());

        (new FrameWriter($filesystem->writeTo(path('memory://frame.floe')), 0x00))->close();

        static::assertSame(['writeTo', 'close'], $filesystem->calls);
    }
}
