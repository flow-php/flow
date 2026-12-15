<?php

declare(strict_types=1);

namespace Flow\Parquet\Tests\Unit\Thrift;

use Flow\Parquet\Exception\RuntimeException;
use Flow\Parquet\Thrift\PhpFileStream;
use PHPUnit\Framework\TestCase;

use function fclose;
use function fopen;
use function fwrite;
use function rewind;
use function stream_get_contents;
use function stream_socket_pair;

use const STREAM_IPPROTO_IP;
use const STREAM_PF_UNIX;
use const STREAM_SOCK_STREAM;

final class PhpFileStreamTest extends TestCase
{
    public function test_available_is_the_remaining_bytes_of_the_stream(): void
    {
        $stream = new PhpFileStream(self::memory('parquet'));

        static::assertSame(7, $stream->available());

        $stream->read(3);

        static::assertSame(4, $stream->available());
    }

    public function test_read_returns_exactly_the_requested_bytes(): void
    {
        $stream = new PhpFileStream(self::memory('parquet'));

        static::assertSame('par', $stream->read(3));
        static::assertSame('quet', $stream->read(4));
    }

    public function test_a_read_past_the_end_of_the_stream_throws(): void
    {
        $stream = new PhpFileStream(self::memory('abc'));

        $this->expectException(RuntimeException::class);
        $this->expectExceptionMessageIsOrContains(
            'Parquet data ends early: 6 bytes requested, 3 available, the file is truncated or corrupt',
        );

        $stream->read(6);
    }

    public function test_a_length_far_beyond_the_stream_throws_without_allocating_it(): void
    {
        $stream = new PhpFileStream(self::memory('abc'));

        $this->expectException(RuntimeException::class);
        $this->expectExceptionMessageIsOrContains(
            'Parquet data ends early: ' . (1 << 40) . ' bytes requested, 3 available, the file is truncated or corrupt',
        );

        $stream->read(1 << 40);
    }

    public function test_a_read_from_a_drained_stream_throws(): void
    {
        $stream = new PhpFileStream(self::memory(''));

        $this->expectException(RuntimeException::class);
        $this->expectExceptionMessageIsOrContains(
            'Parquet data ends early: 1 bytes requested, 0 available, the file is truncated or corrupt',
        );

        $stream->read(1);
    }

    public function test_a_read_collects_the_chunks_of_a_stream_that_returns_less_than_asked(): void
    {
        $pair = stream_socket_pair(STREAM_PF_UNIX, STREAM_SOCK_STREAM, STREAM_IPPROTO_IP);
        static::assertIsArray($pair);
        [$reader, $writer] = $pair;
        fwrite($writer, 'abc');
        fwrite($writer, 'def');
        fclose($writer);

        static::assertSame('abcdef', new PhpFileStream($reader)->read(6));
    }

    public function test_a_socket_that_closes_mid_read_throws_with_the_bytes_read(): void
    {
        $pair = stream_socket_pair(STREAM_PF_UNIX, STREAM_SOCK_STREAM, STREAM_IPPROTO_IP);
        static::assertIsArray($pair);
        [$reader, $writer] = $pair;
        fwrite($writer, 'abc');
        fclose($writer);

        $this->expectException(RuntimeException::class);
        $this->expectExceptionMessageIsOrContains(
            'Parquet data ends early: 6 bytes requested, 3 available, the file is truncated or corrupt',
        );

        new PhpFileStream($reader)->read(6);
    }

    public function test_a_closed_stream_rejects_read(): void
    {
        $stream = new PhpFileStream(self::memory('parquet'));
        $stream->close();

        $this->expectException(RuntimeException::class);
        $this->expectExceptionMessageIsOrContains('Parquet stream is closed');

        $stream->read(1);
    }

    public function test_a_closed_stream_rejects_available(): void
    {
        $stream = new PhpFileStream(self::memory('parquet'));
        $stream->close();

        $this->expectException(RuntimeException::class);
        $this->expectExceptionMessageIsOrContains('Parquet stream is closed');

        $stream->available();
    }

    public function test_a_closed_stream_rejects_write(): void
    {
        $stream = new PhpFileStream(self::memory(''));
        $stream->close();

        $this->expectException(RuntimeException::class);
        $this->expectExceptionMessageIsOrContains('Parquet stream is closed');

        $stream->write('a');
    }

    public function test_a_closed_stream_is_not_open_and_cannot_reopen(): void
    {
        $stream = new PhpFileStream(self::memory(''));

        static::assertTrue($stream->isOpen());
        $stream->open();

        $stream->close();
        $stream->close();
        $stream->flush();

        static::assertFalse($stream->isOpen());
        $this->expectException(RuntimeException::class);
        $this->expectExceptionMessageIsOrContains('Parquet stream could not be opened, it is not a resource');

        $stream->open();
    }

    public function test_write_appends_every_byte(): void
    {
        $resource = self::memory('');
        $stream = new PhpFileStream($resource);

        $stream->write('par');
        $stream->write('quet');
        $stream->flush();
        rewind($resource);

        static::assertSame('parquet', stream_get_contents($resource));
    }

    public function test_a_closed_handle_is_not_a_stream_resource(): void
    {
        $resource = self::memory('');
        fclose($resource);

        $this->expectException(RuntimeException::class);
        $this->expectExceptionMessageIsOrContains('Expecting open stream resource');

        new PhpFileStream($resource);
    }

    public function test_available_fails_on_a_stream_without_a_size(): void
    {
        $output = fopen('php://output', 'wb');
        static::assertIsResource($output);

        $this->expectException(RuntimeException::class);
        $this->expectExceptionMessageIsOrContains('Parquet stream cannot measure its remaining bytes');

        new PhpFileStream($output)->available();
    }

    public function test_write_fails_on_a_read_only_stream(): void
    {
        $readOnly = fopen(__FILE__, 'rb');
        static::assertIsResource($readOnly);

        $this->expectException(RuntimeException::class);
        $this->expectExceptionMessageIsOrContains('Parquet stream could not write 3 bytes');

        new PhpFileStream($readOnly)->write('abc');
    }

    /**
     * @return resource
     */
    public static function memory(string $content)
    {
        $resource = fopen('php://memory', 'rb+');
        static::assertIsResource($resource);
        fwrite($resource, $content);
        rewind($resource);

        return $resource;
    }
}
