<?php

declare(strict_types=1);

namespace Flow\Filesystem;

use Flow\Filesystem\Exception\FileChangedException;
use Flow\Filesystem\Exception\RuntimeException;
use Generator;

interface SourceStream extends Stream
{
    public function content(): string;

    /**
     * @param int<1, max> $length number of bytes to read from the stream
     *
     * @return \Generator<string>
     */
    public function iterate(int $length = 1): Generator;

    /**
     * - a read that starts at or after the end returns ''
     * - a read whose length passes the end returns the bytes up to the end
     * - a negative offset counts from the end, an offset before the start reads from the start
     *
     * @param int<1, max> $length number of bytes to read from the stream
     */
    public function read(int $length, int $offset): string;

    /**
     * Yields the stream's lines with the separator stripped: a 0-byte stream yields nothing, a separator that ends the
     * stream opens no further line, and every other empty line is yielded as ''. The separator is matched byte for
     * byte; no "\r" is stripped. "x\ny\n" -> ["x","y"], "x\n\ny" -> ["x","","y"], "x\n\n" -> ["x",""],
     * "x\r\ny" -> ["x\r","y"], "" -> [].
     *
     * @param non-empty-string $separator multi-byte included
     * @param null|int<1, max> $length bytes read per step - a read-chunk hint, never a cap on line length; null lets the implementation choose
     *
     * @return \Generator<string>
     */
    public function readLines(string $separator = "\n", ?int $length = null): Generator;

    /**
     * @return null|int The size of the stream in bytes
     */
    public function size(): ?int;

    /**
     * @return non-empty-string the version that the bytes of this stream come from
     *
     * @throws FileChangedException when the file changed since the first read of this stream
     * @throws RuntimeException when this stream has no version
     */
    public function version(): string;
}
