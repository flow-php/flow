<?php

declare(strict_types=1);

namespace Flow\Filesystem\Stream;

use Flow\Filesystem\DestinationStream;
use Flow\Filesystem\Exception\RuntimeException;
use Flow\Filesystem\Path;
use Flow\Filesystem\SourceStream;
use Generator;

final readonly class VoidStream implements DestinationStream, SourceStream
{
    public function __construct(
        private Path $path,
    ) {}

    public function append(string $data): self
    {
        return $this;
    }

    public function close(): void {}

    public function content(): string
    {
        return '';
    }

    public function fromResource($resource): self
    {
        return $this;
    }

    public function isOpen(): bool
    {
        return true;
    }

    public function iterate(int $length = 1): Generator
    {
        yield from [];
    }

    public function path(): Path
    {
        return $this->path;
    }

    public function read(int $length, int $offset): string
    {
        return '';
    }

    public function readLines(string $separator = "\n", ?int $length = null): Generator
    {
        yield from [];
    }

    public function size(): int
    {
        return 0;
    }

    public function version(): string
    {
        throw new RuntimeException("{$this->path->uri()} has no version, its filesystem does not support replace()");
    }
}
