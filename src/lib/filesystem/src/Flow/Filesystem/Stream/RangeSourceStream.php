<?php

declare(strict_types=1);

namespace Flow\Filesystem\Stream;

use Flow\Filesystem\Exception\InvalidArgumentException;
use Flow\Filesystem\Path;
use Flow\Filesystem\SourceStream;
use Generator;

use function max;
use function min;
use function strlen;
use function strpos;
use function substr;

/**
 * Reads go through the inner read(), so a remote stream fetches only the window.
 */
final readonly class RangeSourceStream implements SourceStream
{
    private const int CHUNK = 1 << 15;

    private int $end;

    /**
     * @var int<0, max>
     */
    private int $start;

    /**
     * @param int $start first byte of the window
     * @param int $end first byte past the window
     */
    public function __construct(
        private SourceStream $stream,
        int $start,
        int $end,
    ) {
        if ($start < 0) {
            throw new InvalidArgumentException('Range start must not be negative, given: ' . $start);
        }

        if ($end < $start) {
            throw new InvalidArgumentException('Range end must not precede its start, given: ' . $start . '..' . $end);
        }

        $this->start = $start;
        $this->end = $end;
    }

    public function close(): void
    {
        $this->stream->close();
    }

    public function content(): string
    {
        $length = $this->end - $this->start;

        return $length < 1 ? '' : $this->stream->read($length, $this->start);
    }

    public function isOpen(): bool
    {
        return $this->stream->isOpen();
    }

    public function iterate(int $length = 1): Generator
    {
        $position = $this->start;

        while (($remaining = min($length, $this->end - $position)) > 0) {
            $chunk = $this->stream->read($remaining, $position);

            if ($chunk === '') {
                return;
            }

            $position += strlen($chunk);

            yield $chunk;
        }
    }

    public function path(): Path
    {
        return $this->stream->path();
    }

    /**
     * @param int $offset relative to the window's start; negative counts back from the window's end
     */
    public function read(int $length, int $offset): string
    {
        $from = $offset < 0 ? max($this->start, $this->end + $offset) : $this->start + $offset;
        $available = $this->end - $from;

        return $available < 1 ? '' : $this->stream->read(min($length, $available), $from);
    }

    public function readLines(string $separator = "\n", ?int $length = null): Generator
    {
        $separatorLength = strlen($separator);
        $line = '';

        for ($offset = 0; ($block = $this->read($length ?? self::CHUNK, $offset)) !== ''; $offset += $blockLength) {
            $blockLength = strlen($block);
            $border = substr($line, max(0, strlen($line) - $separatorLength + 1));
            $split = strpos($border . substr($block, 0, $separatorLength - 1), $separator);
            $position = 0;

            if ($split !== false) {
                yield substr($line, 0, strlen($line) - strlen($border) + $split);
                $line = '';
                $position = $split + $separatorLength - strlen($border);
            }

            for (; ($found = strpos($block, $separator, $position)) !== false; $position = $found + $separatorLength) {
                yield $line . substr($block, $position, $found - $position);
                $line = '';
            }

            $line .= substr($block, $position);
            unset($block); // the next block is read before $block is assigned
        }

        if ($line !== '') {
            yield $line;
        }
    }

    public function size(): int
    {
        return $this->end - $this->start;
    }

    public function version(): string
    {
        return $this->stream->version();
    }

    /**
     * First byte of the window in the inner stream.
     *
     * @return int<0, max>
     */
    public function start(): int
    {
        return $this->start;
    }

    /**
     * First byte past the window in the inner stream: start() + size().
     */
    public function end(): int
    {
        return $this->end;
    }

    /**
     * The stream the window is cut from.
     */
    public function stream(): SourceStream
    {
        return $this->stream;
    }
}
