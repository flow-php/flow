<?php

declare(strict_types=1);

namespace Flow\Filesystem\Local\Memory;

use Flow\Filesystem\Exception\RuntimeException;
use Flow\Filesystem\Path;
use Flow\Filesystem\SourceStream;
use Generator;

use function hash;

final class MemoryFileSourceStream implements SourceStream
{
    private ?string $content = null;

    private bool $read = false;

    /**
     * @var null|non-empty-string
     */
    private ?string $version = null;

    public function __construct(
        private readonly MemoryStream $stream,
    ) {}

    public function close(): void
    {
        $this->stream->close();
    }

    public function content(): string
    {
        $content = $this->stream->content();

        if (!$this->read) {
            $this->content ??= $content;
        }

        return $content;
    }

    public function isOpen(): bool
    {
        return $this->stream->isOpen();
    }

    public function iterate(int $length = 1): Generator
    {
        $this->read = true;

        yield from $this->stream->iterate($length);
    }

    public function path(): Path
    {
        return $this->stream->path();
    }

    public function read(int $length, int $offset): string
    {
        $this->read = true;

        return $this->stream->read($length, $offset);
    }

    public function readLines(string $separator = "\n", ?int $length = null): Generator
    {
        $this->read = true;

        yield from $this->stream->readLines($separator, $length);
    }

    public function size(): ?int
    {
        return $this->stream->size();
    }

    public function version(): string
    {
        if ($this->version === null && $this->content === null && $this->read) {
            throw new RuntimeException("Call version() before you read {$this->path()->uri()} in parts");
        }

        return $this->version ??= hash('xxh128', $this->content ?? $this->stream->content());
    }
}
