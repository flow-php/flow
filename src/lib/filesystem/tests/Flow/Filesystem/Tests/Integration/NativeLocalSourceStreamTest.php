<?php

declare(strict_types=1);

namespace Flow\Filesystem\Tests\Integration;

use Closure;
use Flow\Filesystem\Exception\RuntimeException;
use Flow\Filesystem\Local\NativeLocalFilesystem;
use Flow\Filesystem\SourceStream;
use Flow\Filesystem\Stream\BlockCachedSourceStream;
use Flow\Filesystem\Stream\RangeSourceStream;
use Flow\Filesystem\Telemetry\TraceableSourceStream;
use Flow\Filesystem\Tests\Context\ReadLinesContext;
use Flow\Filesystem\Tests\Mother\FilesystemTelemetryConfigMother;
use Generator;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\Attributes\DataProviderExternal;
use PHPUnit\Framework\Attributes\TestWith;

use function Flow\Filesystem\DSL\native_local_filesystem;
use function Flow\Filesystem\DSL\path;
use function Flow\Telemetry\DSL\memory_span_processor;
use function Flow\Telemetry\DSL\void_exporter;
use function hash;
use function implode;
use function iterator_to_array;
use function rename;
use function strlen;

final class NativeLocalSourceStreamTest extends NativeLocalFilesystemTestCase
{
    /**
     * @return \Generator<int, array{int<1, max>}>
     */
    public static function line_lengths(): Generator
    {
        yield [1];
        yield [7];
        yield [10];
        yield [20];
        yield [30];
        yield [40];
        yield [1024];
    }

    /**
     * @return \Generator<string, array{Closure(SourceStream): mixed}>
     */
    public static function partial_reads(): Generator
    {
        yield 'read' => [static fn(SourceStream $stream): mixed => $stream->read(1, 0)];
        yield 'iterate' => [static fn(SourceStream $stream): mixed => $stream->iterate(1)->current()];
        yield 'readLines' => [static fn(SourceStream $stream): mixed => $stream->readLines()->current()];
    }

    public function test_size_reads_the_open_file(): void
    {
        $this->givenFileExists(__DIR__ . '/var/sized.txt', 'twelve bytes');
        $this->givenFileExists(__DIR__ . '/var/other.txt', 'other');

        $stream = native_local_filesystem()->readFrom(path(__DIR__ . '/var/sized.txt'));

        static::assertSame(12, $stream->size());

        // a rename-over puts another file under the path; the open handle still reads the file it opened
        rename(__DIR__ . '/var/other.txt', __DIR__ . '/var/sized.txt');

        static::assertSame(12, $stream->size());
        static::assertSame('twelve bytes', $stream->content());

        $stream->close();
    }

    public function test_closing_a_stream_while_its_lines_are_being_iterated(): void
    {
        $this->givenFileExists(__DIR__ . '/var/file.txt', "x\ny\nz");

        $stream = native_local_filesystem()->readFrom(path(__DIR__ . '/var/file.txt'));
        $lines = $stream->readLines();

        static::assertSame('x', $lines->current());

        $stream->close();

        $this->expectException(RuntimeException::class);
        $this->expectExceptionMessageIsOrContains('Cannot read from closed stream');

        $lines->next();
    }

    public function test_closing_a_stream_while_it_is_being_iterated(): void
    {
        $this->givenFileExists(__DIR__ . '/var/file.txt', 'xyz');

        $stream = native_local_filesystem()->readFrom(path(__DIR__ . '/var/file.txt'));
        $chunks = $stream->iterate();

        static::assertSame('x', $chunks->current());

        $stream->close();

        $this->expectException(RuntimeException::class);
        $this->expectExceptionMessageIsOrContains('Cannot read from closed stream');

        $chunks->next();
    }

    public function test_iterating_through_blob(): void
    {
        $content = <<<'TEXT'
            This is some
            multi line file
            that we are storing on azure blob
            TEXT;
        $this->givenFileExists(__DIR__ . '/var/file.txt', $content);

        $stream = new NativeLocalFilesystem()->readFrom(path(__DIR__ . '/var/file.txt'));

        static::assertSame($content, implode('', iterator_to_array($stream->iterate())));

        $stream->close();
    }

    public function test_reading_from_blob_by_limit_and_offset(): void
    {
        $content = <<<'TEXT'
            This is some
            multi line file
            that we are storing on azure blob
            TEXT;
        $this->givenFileExists(__DIR__ . '/var/file.txt', $content);

        $stream = new NativeLocalFilesystem()->readFrom(path(__DIR__ . '/var/file.txt'));

        static::assertSame($content, $stream->content());

        static::assertSame('This is some', $stream->read(12, 0));
        static::assertSame(12, strlen($stream->read(12, 0)));
        static::assertSame('multi line file', $stream->read(15, 13));
        static::assertSame(15, strlen($stream->read(15, 13)));
        static::assertSame('that we are storing on azure blob', $stream->read(33, 29));
        static::assertSame(33, strlen($stream->read(33, 29)));

        $stream->close();
    }

    /**
     * @param int<1, max> $length
     */
    #[TestWith([5, -3, '789'])]
    #[TestWith([5, -20, '01234'])]
    public function test_a_negative_offset_reads_from_the_end_after_another_read(
        int $length,
        int $offset,
        string $expected,
    ): void {
        $this->givenFileExists(__DIR__ . '/var/file.txt', '0123456789');

        $stream = native_local_filesystem()->readFrom(path(__DIR__ . '/var/file.txt'));
        $stream->read(2, 3);

        static::assertSame($expected, $stream->read($length, $offset));

        $stream->close();
    }

    /**
     * @param int<1, max> $lineLength
     */
    #[DataProvider('line_lengths')]
    public function test_reading_lines_from_file(int $lineLength): void
    {
        $content = <<<'TEXT'
            This is some
            multi line file
            that we are storing on azure blob
            TEXT;
        $this->givenFileExists(__DIR__ . '/var/file.txt', $content);

        $stream = new NativeLocalFilesystem()->readFrom(path(__DIR__ . '/var/file.txt'));

        static::assertSame($content, $stream->content());

        $lines = $stream->readLines(length: $lineLength);
        static::assertSame('This is some', $lines->current());
        $lines->next();
        static::assertSame('multi line file', $lines->current());
        $lines->next();
        static::assertSame('that we are storing on azure blob', $lines->current());
        $lines->next();
        static::assertNull($lines->current());

        $stream->close();
    }

    public function test_read_lines_from_a_closed_stream_throws(): void
    {
        $this->givenFileExists(__DIR__ . '/var/file.txt', "x\ny");

        $stream = native_local_filesystem()->readFrom(path(__DIR__ . '/var/file.txt'));
        $stream->close();

        $this->expectException(RuntimeException::class);
        $this->expectExceptionMessageIsOrContains('Cannot read from closed stream');

        $stream->readLines()->current();
    }

    /**
     * @param non-empty-string $separator
     * @param null|int<1, max> $length
     * @param list<string> $expected
     */
    #[DataProviderExternal(ReadLinesContext::class, 'cases')]
    public function test_read_lines_conforms_to_the_source_stream_contract(
        string $content,
        string $separator,
        ?int $length,
        array $expected,
    ): void {
        $this->givenFileExists(__DIR__ . '/var/file.txt', $content);

        $stream = native_local_filesystem()->readFrom(path(__DIR__ . '/var/file.txt'));

        static::assertSame($expected, iterator_to_array($stream->readLines($separator, $length)));

        $stream->close();
    }

    /**
     * @param Closure(SourceStream): mixed $call
     */
    #[DataProviderExternal(ReadLinesContext::class, 'calls_between_two_steps')]
    public function test_iterate_is_not_moved_by_a_call_between_two_steps(Closure $call): void
    {
        $this->givenFileExists(__DIR__ . '/var/file.txt', '0123456789');
        $stream = native_local_filesystem()->readFrom(path(__DIR__ . '/var/file.txt'));

        static::assertSame(
            ['012', '345', '678', '9'],
            ReadLinesContext::pieces($stream, $stream->iterate(3), $call, 6),
        );

        $stream->close();
    }

    /**
     * @param Closure(SourceStream): mixed $call
     */
    #[DataProviderExternal(ReadLinesContext::class, 'calls_between_two_steps')]
    public function test_read_lines_is_not_moved_by_a_call_between_two_steps(Closure $call): void
    {
        $this->givenFileExists(__DIR__ . '/var/file.txt', "ab\ncd\nef");
        $stream = native_local_filesystem()->readFrom(path(__DIR__ . '/var/file.txt'));

        static::assertSame(
            ['ab', 'cd', 'ef'],
            ReadLinesContext::pieces($stream, $stream->readLines(length: 2), $call, 6),
        );

        $stream->close();
    }

    /**
     * @param Closure(SourceStream): mixed $call
     */
    #[DataProviderExternal(ReadLinesContext::class, 'calls_between_two_steps')]
    public function test_iterate_of_a_window_is_not_moved_by_a_call_between_two_steps(Closure $call): void
    {
        $this->givenFileExists(__DIR__ . '/var/file.txt', '>>0123456789<<');
        $stream = new RangeSourceStream(native_local_filesystem()->readFrom(path(__DIR__ . '/var/file.txt')), 2, 12);

        static::assertSame(
            ['012', '345', '678', '9'],
            ReadLinesContext::pieces($stream, $stream->iterate(3), $call, 6),
        );

        $stream->close();
    }

    /**
     * @param Closure(SourceStream): mixed $call
     */
    #[DataProviderExternal(ReadLinesContext::class, 'calls_between_two_steps')]
    public function test_read_lines_of_a_window_is_not_moved_by_a_call_between_two_steps(Closure $call): void
    {
        $this->givenFileExists(__DIR__ . '/var/file.txt', ">>ab\ncd\nef<<");
        $stream = new RangeSourceStream(native_local_filesystem()->readFrom(path(__DIR__ . '/var/file.txt')), 2, 10);

        static::assertSame(
            ['ab', 'cd', 'ef'],
            ReadLinesContext::pieces($stream, $stream->readLines(length: 2), $call, 6),
        );

        $stream->close();
    }

    /**
     * @param Closure(SourceStream): mixed $call
     */
    #[DataProviderExternal(ReadLinesContext::class, 'calls_between_two_steps')]
    public function test_iterate_of_a_block_cached_file_is_not_moved_by_a_call_between_two_steps(Closure $call): void
    {
        $this->givenFileExists(__DIR__ . '/var/file.txt', '0123456789');
        $stream = new BlockCachedSourceStream(native_local_filesystem()->readFrom(path(__DIR__ . '/var/file.txt')), 4);

        static::assertSame(
            ['012', '345', '678', '9'],
            ReadLinesContext::pieces($stream, $stream->iterate(3), $call, 6),
        );

        $stream->close();
    }

    /**
     * @param Closure(SourceStream): mixed $call
     */
    #[DataProviderExternal(ReadLinesContext::class, 'calls_between_two_steps')]
    public function test_read_lines_of_a_block_cached_file_is_not_moved_by_a_call_between_two_steps(Closure $call): void
    {
        $this->givenFileExists(__DIR__ . '/var/file.txt', "ab\ncd\nef");
        $stream = new BlockCachedSourceStream(native_local_filesystem()->readFrom(path(__DIR__ . '/var/file.txt')), 4);

        static::assertSame(
            ['ab', 'cd', 'ef'],
            ReadLinesContext::pieces($stream, $stream->readLines(length: 2), $call, 6),
        );

        $stream->close();
    }

    /**
     * @param Closure(SourceStream): mixed $call
     */
    #[DataProviderExternal(ReadLinesContext::class, 'calls_between_two_steps')]
    public function test_read_lines_of_a_traced_file_is_not_moved_by_a_call_between_two_steps(Closure $call): void
    {
        $this->givenFileExists(__DIR__ . '/var/file.txt', "ab\ncd\nef");
        $stream = new TraceableSourceStream(
            native_local_filesystem()->readFrom(path(__DIR__ . '/var/file.txt')),
            FilesystemTelemetryConfigMother::create(memory_span_processor(void_exporter())),
        );

        static::assertSame(
            ['ab', 'cd', 'ef'],
            ReadLinesContext::pieces($stream, $stream->readLines(length: 2), $call, 6),
        );

        $stream->close();
    }

    public function test_version_is_equal_before_and_after_content(): void
    {
        $this->givenFileExists(__DIR__ . '/var/file.txt', 'first');
        $fs = native_local_filesystem();
        $before = $fs->readFrom(path(__DIR__ . '/var/file.txt'));
        $after = $fs->readFrom(path(__DIR__ . '/var/file.txt'));

        static::assertSame(hash('xxh128', 'first'), $before->version());
        static::assertSame('first', $before->content());
        static::assertSame('first', $after->content());
        static::assertSame($before->version(), $after->version());

        $before->close();
        $after->close();
    }

    public function test_version_belongs_to_the_first_content_after_an_in_place_write(): void
    {
        $this->givenFileExists(__DIR__ . '/var/file.txt', 'first');
        $stream = native_local_filesystem()->readFrom(path(__DIR__ . '/var/file.txt'));
        $stream->content();
        $this->givenFileExists(__DIR__ . '/var/file.txt', 'other');

        static::assertSame('other', $stream->content());

        $stream->close();

        static::assertSame(hash('xxh128', 'first'), $stream->version());
    }

    public function test_version_before_any_read_is_kept_after_an_in_place_write(): void
    {
        $this->givenFileExists(__DIR__ . '/var/file.txt', 'first');
        $stream = native_local_filesystem()->readFrom(path(__DIR__ . '/var/file.txt'));
        $stream->version();
        $this->givenFileExists(__DIR__ . '/var/file.txt', 'other');

        static::assertSame('other', $stream->content());
        static::assertSame(hash('xxh128', 'first'), $stream->version());

        $stream->close();
    }

    /**
     * @param Closure(SourceStream): mixed $read
     */
    #[DataProvider('partial_reads')]
    public function test_version_after_a_partial_read_is_refused_also_after_content(Closure $read): void
    {
        $this->givenFileExists(__DIR__ . '/var/file.txt', 'first');
        $stream = native_local_filesystem()->readFrom(path(__DIR__ . '/var/file.txt'));
        $read($stream);
        $stream->content();

        $this->expectException(RuntimeException::class);
        $this->expectExceptionMessageIsOrContains('Call version() before you read ');

        $stream->version();
    }

    /**
     * @param Closure(SourceStream): mixed $read
     */
    #[DataProvider('partial_reads')]
    public function test_version_taken_before_a_partial_read_is_kept(Closure $read): void
    {
        $this->givenFileExists(__DIR__ . '/var/file.txt', 'first');
        $stream = native_local_filesystem()->readFrom(path(__DIR__ . '/var/file.txt'));
        $version = $stream->version();
        $read($stream);

        static::assertSame($version, $stream->version());
    }

    public function test_version_of_a_closed_unread_stream_is_refused(): void
    {
        $this->givenFileExists(__DIR__ . '/var/file.txt', 'first');
        $stream = native_local_filesystem()->readFrom(path(__DIR__ . '/var/file.txt'));
        $stream->close();

        $this->expectException(RuntimeException::class);
        $this->expectExceptionMessageIsOrContains('Cannot read from closed stream');

        $stream->version();
    }
}
