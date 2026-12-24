<?php

declare(strict_types=1);

namespace Flow\Filesystem\Tests\Context;

use Closure;
use Flow\Filesystem\SourceStream;
use Generator;

use function count;

final class ReadLinesContext
{
    /**
     * @return Generator<string, array{string, non-empty-string, null|int<1, max>, list<string>}>
     */
    public static function cases(): Generator
    {
        yield 'empty stream' => ['', "\n", null, []];
        yield 'lone separator' => ["\n", "\n", null, ['']];
        yield 'trailing empty line' => ["x\n\n", "\n", null, ['x', '']];
        yield 'trailing separator' => ["x\ny\n", "\n", null, ['x', 'y']];
        yield 'no trailing separator' => ["x\ny", "\n", null, ['x', 'y']];
        yield 'empty middle line' => ["x\n\ny", "\n", null, ['x', '', 'y']];
        yield 'last line zero' => ["x\n0", "\n", null, ['x', '0']];
        yield 'multi-byte separator, trailing' => ['x||y||', '||', null, ['x', 'y']];
        yield 'multi-byte separator, once' => ['x||y', '||', null, ['x', 'y']];
        yield 'crlf separator' => ["x\r\ny", "\r\n", null, ['x', 'y']];
        yield 'separator split across chunks' => ['x||y||z', '||', 2, ['x', 'y', 'z']];
        yield 'separator split across three chunks' => ['x|||y', '|||', 1, ['x', 'y']];
        yield 'separator that overlaps itself across chunks' => ['aaab', 'aa', 1, ['', 'ab']];
        yield 'crlf split across chunks' => ["ab\r\ncd", "\r\n", 3, ['ab', 'cd']];
        yield 'length is a read hint, not a line cap' => ["abcdefgh\nij", "\n", 4, ['abcdefgh', 'ij']];
        yield 'carriage return kept' => ["x\r\ny", "\n", null, ["x\r", 'y']];
    }

    /**
     * @return Generator<string, array{Closure(SourceStream): mixed}>
     */
    public static function calls_between_two_steps(): Generator
    {
        yield 'read' => [static fn(SourceStream $stream): mixed => $stream->read(1, 0)];
        yield 'content' => [static fn(SourceStream $stream): mixed => $stream->content()];
        yield 'size' => [static fn(SourceStream $stream): mixed => $stream->size()];
        yield 'iterate' => [static function (SourceStream $stream): void {
            $stream->iterate(1)->next();
        }];
        yield 'readLines' => [static function (SourceStream $stream): void {
            $stream->readLines(length: 1)->next();
        }];
    }

    /**
     * @param Generator<string> $pass
     * @param Closure(SourceStream): mixed $call
     *
     * @return list<string> the pieces of the pass, at most $steps
     */
    public static function pieces(SourceStream $stream, Generator $pass, Closure $call, int $steps): array
    {
        $pieces = [];

        while (count($pieces) < $steps && $pass->valid()) {
            $pieces[] = $pass->current();
            $call($stream);
            $pass->next();
        }

        return $pieces;
    }

    /**
     * @return Generator<string, array{string, non-empty-string, null|int<1, max>, list<string>}>
     */
    public static function non_empty_cases(): Generator
    {
        foreach (self::cases() as $name => $case) {
            if ($case[0] !== '') {
                yield $name => $case;
            }
        }
    }
}
