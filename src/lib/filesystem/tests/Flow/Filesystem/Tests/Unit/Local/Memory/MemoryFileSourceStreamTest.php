<?php

declare(strict_types=1);

namespace Flow\Filesystem\Tests\Unit\Local\Memory;

use Closure;
use Flow\Filesystem\Exception\RuntimeException;
use Flow\Filesystem\Local\Memory\Memory;
use Flow\Filesystem\Local\Memory\MemoryFileSourceStream;
use Flow\Filesystem\SourceStream;
use Flow\Filesystem\Tests\Context\ReadLinesContext;
use Generator;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\Attributes\DataProviderExternal;
use PHPUnit\Framework\Attributes\TestWith;
use PHPUnit\Framework\TestCase;

use function Flow\Filesystem\DSL\memory_filesystem;
use function Flow\Filesystem\DSL\path;
use function hash;
use function iterator_to_array;

final class MemoryFileSourceStreamTest extends TestCase
{
    /**
     * @return Generator<string, array{Closure(SourceStream): mixed}>
     */
    public static function partial_reads(): Generator
    {
        yield 'read' => [static fn(SourceStream $stream): mixed => $stream->read(1, 0)];
        yield 'iterate' => [static fn(SourceStream $stream): mixed => $stream->iterate(1)->current()];
        yield 'readLines' => [static fn(SourceStream $stream): mixed => $stream->readLines()->current()];
    }

    public function test_reads_delegate_and_stay_live(): void
    {
        $file = new Memory()->for(path('memory://file.txt'));
        $file->append("a\nb");
        $stream = new MemoryFileSourceStream($file);
        $file->append("\nc");

        static::assertSame("a\nb\nc", $stream->content());
        static::assertSame(['a', 'b', 'c'], iterator_to_array($stream->readLines()));
        static::assertSame(["a\nb", "\nc"], iterator_to_array($stream->iterate(3)));
        static::assertSame('b', $stream->read(1, 2));
        static::assertSame(5, $stream->size());
        static::assertSame('memory://file.txt', $stream->path()->uri());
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
        $file = new Memory()->for(path('memory://file.txt'));
        $file->append('0123456789');
        $stream = new MemoryFileSourceStream($file);
        $stream->read(2, 3);

        static::assertSame($expected, $stream->read($length, $offset));
    }

    /**
     * @param Closure(SourceStream): mixed $call
     */
    #[DataProviderExternal(ReadLinesContext::class, 'calls_between_two_steps')]
    public function test_iterate_is_not_moved_by_a_call_between_two_steps(Closure $call): void
    {
        $file = new Memory()->for(path('memory://file.txt'));
        $file->append('0123456789');
        $stream = new MemoryFileSourceStream($file);

        static::assertSame(
            ['012', '345', '678', '9'],
            ReadLinesContext::pieces($stream, $stream->iterate(3), $call, 6),
        );
    }

    /**
     * @param Closure(SourceStream): mixed $call
     */
    #[DataProviderExternal(ReadLinesContext::class, 'calls_between_two_steps')]
    public function test_read_lines_is_not_moved_by_a_call_between_two_steps(Closure $call): void
    {
        $file = new Memory()->for(path('memory://file.txt'));
        $file->append("ab\ncd\nef");
        $stream = new MemoryFileSourceStream($file);

        static::assertSame(
            ['ab', 'cd', 'ef'],
            ReadLinesContext::pieces($stream, $stream->readLines(length: 2), $call, 6),
        );
    }

    public function test_read_lines_is_not_moved_by_the_version_of_another_reader(): void
    {
        $filesystem = memory_filesystem();
        $filesystem->writeTo(path('memory://file.txt'))->append("ab\ncd\nef")->close();
        $stream = $filesystem->readFrom(path('memory://file.txt'));

        static::assertSame(
            ['ab', 'cd', 'ef'],
            ReadLinesContext::pieces(
                $stream,
                $stream->readLines(),
                static fn(): mixed => $filesystem->readFrom(path('memory://file.txt'))->version(),
                6,
            ),
        );
    }

    public function test_close_keeps_the_file_readable(): void
    {
        $file = new Memory()->for(path('memory://file.txt'));
        $file->append('first');
        $stream = new MemoryFileSourceStream($file);
        $stream->close();

        static::assertTrue($stream->isOpen());
        static::assertSame('first', $stream->content());
    }

    public function test_version_before_any_read_is_kept(): void
    {
        $file = new Memory()->for(path('memory://file.txt'));
        $file->append('first');
        $stream = new MemoryFileSourceStream($file);

        static::assertSame(hash('xxh128', 'first'), $stream->version());

        $file->append('second');

        static::assertSame('firstsecond', $stream->content());
        static::assertSame(hash('xxh128', 'first'), $stream->version());
    }

    public function test_version_belongs_to_the_first_content(): void
    {
        $file = new Memory()->for(path('memory://file.txt'));
        $file->append('first');
        $stream = new MemoryFileSourceStream($file);
        $stream->content();
        $file->append('second');

        static::assertSame('firstsecond', $stream->content());
        static::assertSame(hash('xxh128', 'first'), $stream->version());
    }

    public function test_version_of_an_empty_first_content(): void
    {
        $file = new Memory()->for(path('memory://file.txt'));
        $stream = new MemoryFileSourceStream($file);
        $stream->content();
        $file->append('second');

        static::assertSame(hash('xxh128', ''), $stream->version());
    }

    /**
     * @param Closure(SourceStream): mixed $read
     */
    #[DataProvider('partial_reads')]
    public function test_version_after_a_partial_read_is_refused_also_after_content(Closure $read): void
    {
        $file = new Memory()->for(path('memory://file.txt'));
        $file->append('first');
        $stream = new MemoryFileSourceStream($file);
        $read($stream);
        $stream->content();

        $this->expectException(RuntimeException::class);
        $this->expectExceptionMessageIsOrContains('Call version() before you read memory://file.txt in parts');

        $stream->version();
    }

    public function test_version_after_a_generator_that_never_started_is_known(): void
    {
        $file = new Memory()->for(path('memory://file.txt'));
        $file->append('first');
        $stream = new MemoryFileSourceStream($file);
        $stream->iterate();
        $stream->readLines();

        static::assertSame(hash('xxh128', 'first'), $stream->version());
    }

    /**
     * @param Closure(SourceStream): mixed $read
     */
    #[DataProvider('partial_reads')]
    public function test_version_taken_before_a_partial_read_is_kept(Closure $read): void
    {
        $file = new Memory()->for(path('memory://file.txt'));
        $file->append('first');
        $stream = new MemoryFileSourceStream($file);
        $version = $stream->version();
        $read($stream);

        static::assertSame($version, $stream->version());
    }

    /**
     * @param Closure(SourceStream): mixed $read
     */
    #[DataProvider('partial_reads')]
    public function test_version_of_the_first_content_survives_a_partial_read(Closure $read): void
    {
        $file = new Memory()->for(path('memory://file.txt'));
        $file->append('first');
        $stream = new MemoryFileSourceStream($file);
        $stream->content();
        $read($stream);

        static::assertSame(hash('xxh128', 'first'), $stream->version());
    }
}
