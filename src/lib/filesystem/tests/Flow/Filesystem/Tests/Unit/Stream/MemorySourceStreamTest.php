<?php

declare(strict_types=1);

namespace Flow\Filesystem\Tests\Unit\Stream;

use Closure;
use Flow\Filesystem\Exception\RuntimeException;
use Flow\Filesystem\SourceStream;
use Flow\Filesystem\Stream\MemorySourceStream;
use Flow\Filesystem\Tests\Context\ReadLinesContext;
use PHPUnit\Framework\Attributes\DataProviderExternal;
use PHPUnit\Framework\TestCase;

use function iterator_to_array;

final class MemorySourceStreamTest extends TestCase
{
    /**
     * @param non-empty-string $content
     * @param non-empty-string $separator
     * @param null|int<1, max> $length
     * @param list<string> $expected
     */
    #[DataProviderExternal(ReadLinesContext::class, 'non_empty_cases')]
    public function test_read_lines_conforms_to_the_source_stream_contract(
        string $content,
        string $separator,
        ?int $length,
        array $expected,
    ): void {
        static::assertSame(
            $expected,
            iterator_to_array(new MemorySourceStream($content)->readLines($separator, $length)),
        );
    }

    /**
     * @param Closure(SourceStream): mixed $call
     */
    #[DataProviderExternal(ReadLinesContext::class, 'calls_between_two_steps')]
    public function test_iterate_is_not_moved_by_a_call_between_two_steps(Closure $call): void
    {
        $stream = new MemorySourceStream('0123456789');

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
        $stream = new MemorySourceStream("ab\ncd\nef");

        static::assertSame(
            ['ab', 'cd', 'ef'],
            ReadLinesContext::pieces($stream, $stream->readLines(length: 2), $call, 6),
        );
    }

    public function test_version_is_refused(): void
    {
        $this->expectException(RuntimeException::class);
        $this->expectExceptionMessageIsOrContains('has no version, its filesystem does not support replace()');

        new MemorySourceStream('abc')->version();
    }
}
