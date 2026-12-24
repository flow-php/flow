<?php

declare(strict_types=1);

namespace Flow\Filesystem\Tests\Unit\Stream;

use Closure;
use Flow\Filesystem\Exception\InvalidArgumentException;
use Flow\Filesystem\Local\Memory\Memory;
use Flow\Filesystem\Local\Memory\MemoryFileSourceStream;
use Flow\Filesystem\SourceStream;
use Flow\Filesystem\Stream\RangeSourceStream;
use Flow\Filesystem\Stream\StringSourceStream;
use Flow\Filesystem\Tests\Context\ReadLinesContext;
use PHPUnit\Framework\Attributes\DataProviderExternal;
use PHPUnit\Framework\Attributes\TestWith;
use PHPUnit\Framework\TestCase;

use function Flow\Filesystem\DSL\path;
use function iterator_to_array;
use function strlen;

final class RangeSourceStreamTest extends TestCase
{
    public function test_a_negative_start_is_rejected(): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessageIsOrContains('Range start must not be negative, given: -1');

        new RangeSourceStream(new StringSourceStream(path('memory://range.bin'), 'abc'), -1, 2);
    }

    public function test_an_end_before_the_start_is_rejected(): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessageIsOrContains('Range end must not precede its start, given: 2..1');

        new RangeSourceStream(new StringSourceStream(path('memory://range.bin'), 'abc'), 2, 1);
    }

    public function test_an_empty_window_reads_nothing(): void
    {
        $range = new RangeSourceStream(new StringSourceStream(path('memory://range.bin'), 'abcdef'), 3, 3);

        static::assertSame('', $range->content());
        static::assertSame(0, $range->size());
        static::assertSame([], iterator_to_array($range->iterate(2)));
        static::assertSame([], iterator_to_array($range->readLines()));
        static::assertSame('', $range->read(10, 0));
    }

    public function test_content_is_the_window(): void
    {
        static::assertSame(
            'cde',
            new RangeSourceStream(new StringSourceStream(path('memory://range.bin'), 'abcdefg'), 2, 5)->content(),
        );
    }

    public function test_exposes_its_window_and_inner_stream(): void
    {
        $inner = new StringSourceStream(path('memory://range.bin'), 'abcdefg');
        $range = new RangeSourceStream($inner, 2, 5);

        static::assertSame($inner, $range->stream());
        static::assertSame(2, $range->start());
        static::assertSame(5, $range->end());
        static::assertSame($range->start() + $range->size(), $range->end());
        static::assertSame(3, new RangeSourceStream($inner, 3, 3)->end());
    }

    public function test_it_delegates_path_and_open_state(): void
    {
        $range = new RangeSourceStream(new StringSourceStream(path('memory://range.bin'), 'abc'), 0, 3);

        static::assertSame('memory://range.bin', $range->path()->uri());
        static::assertTrue($range->isOpen());
    }

    public function test_iterate_stops_at_the_window_end(): void
    {
        static::assertSame(
            ['cd', 'ef', 'g'],
            iterator_to_array(
                new RangeSourceStream(new StringSourceStream(path('memory://range.bin'), 'abcdefghij'), 2, 7)->iterate(
                    2,
                ),
                false,
            ),
        );
    }

    public function test_iterate_stops_when_the_inner_stream_ends_early(): void
    {
        static::assertSame(
            ['cd'],
            iterator_to_array(
                new RangeSourceStream(new StringSourceStream(path('memory://range.bin'), 'abcd'), 2, 10)->iterate(4),
                false,
            ),
        );
    }

    /**
     * @param int<1, max> $length
     */
    #[TestWith([0, 2, 'cd'])]
    #[TestWith([2, 10, 'ef'])]
    #[TestWith([4, 2, ''])]
    #[TestWith([-2, 5, 'ef'])]
    #[TestWith([-10, 2, 'cd'])]
    public function test_read_is_relative_to_the_window(int $offset, int $length, string $expected): void
    {
        static::assertSame($expected, new RangeSourceStream(
            new StringSourceStream(path('memory://range.bin'), 'abcdefgh'),
            2,
            6,
        )->read($length, $offset));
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
        $padded = '>>' . $content . '<<';

        static::assertSame($expected, iterator_to_array(
            new RangeSourceStream(
                new StringSourceStream(path('memory://range.bin'), $padded),
                2,
                2 + strlen($content),
            )->readLines($separator, $length),
            false,
        ));
    }

    /**
     * @param Closure(SourceStream): mixed $call
     */
    #[DataProviderExternal(ReadLinesContext::class, 'calls_between_two_steps')]
    public function test_iterate_over_a_memory_file_is_not_moved_by_a_call_between_two_steps(Closure $call): void
    {
        $file = new Memory()->for(path('memory://range.bin'));
        $file->append('>>0123456789<<');
        $stream = new RangeSourceStream(new MemoryFileSourceStream($file), 2, 12);

        static::assertSame(
            ['012', '345', '678', '9'],
            ReadLinesContext::pieces($stream, $stream->iterate(3), $call, 6),
        );
    }

    /**
     * @param Closure(SourceStream): mixed $call
     */
    #[DataProviderExternal(ReadLinesContext::class, 'calls_between_two_steps')]
    public function test_read_lines_over_a_memory_file_is_not_moved_by_a_call_between_two_steps(Closure $call): void
    {
        $file = new Memory()->for(path('memory://range.bin'));
        $file->append(">>ab\ncd\nef<<");
        $stream = new RangeSourceStream(new MemoryFileSourceStream($file), 2, 10);

        static::assertSame(
            ['ab', 'cd', 'ef'],
            ReadLinesContext::pieces($stream, $stream->readLines(length: 2), $call, 6),
        );
    }

    public function test_size_is_the_window_length(): void
    {
        static::assertSame(
            3,
            new RangeSourceStream(new StringSourceStream(path('memory://range.bin'), 'abcdefg'), 2, 5)->size(),
        );
    }

    public function test_version_delegates_to_the_inner_stream(): void
    {
        $inner = $this->createStub(SourceStream::class);
        $inner->method('version')->willReturn('etag');

        static::assertSame('etag', new RangeSourceStream($inner, 0, 1)->version());
    }
}
