<?php

declare(strict_types=1);

namespace Flow\Filesystem\Local\Memory;

use Flow\Filesystem\DestinationStream;
use Flow\Filesystem\Exception\FileChangedException;
use Flow\Filesystem\Exception\FileExistsException;
use Flow\Filesystem\Exception\InvalidArgumentException;
use Flow\Filesystem\Exception\RuntimeException;
use Flow\Filesystem\Path;
use Generator;

use function fclose;
use function feof;
use function fread;
use function fseek;
use function fstat;
use function ftell;
use function fwrite;
use function hash;
use function is_resource;
use function max;
use function min;
use function stream_get_contents;
use function stream_get_line;
use function strlen;

use const PHP_INT_MAX;

final class MemoryStream implements DestinationStream
{
    /**
     * @var null|non-empty-string
     */
    private ?string $version = null;

    /**
     * @param resource $handle
     */
    public function __construct(
        private $handle,
        private readonly Path $path,
        private ?Memory $registerIn = null,
        private readonly ?string $replaces = null,
    ) {
        if (!is_resource($this->handle)) {
            throw new InvalidArgumentException('Invalid memory stream handle');
        }
    }

    public function __destruct()
    {
        if (is_resource($this->handle)) {
            fclose($this->handle);
        }
    }

    public function append(string $data): DestinationStream
    {
        fseek($this->handle, 0, SEEK_END);
        $written = fwrite($this->handle, $data);

        if ($written === false || $written !== strlen($data)) {
            throw new RuntimeException(
                'Failed to write all bytes to stream, expected '
                . strlen($data)
                . ' bytes, written: '
                . ($written === false ? '0' : $written),
            );
        }

        return $this;
    }

    /**
     * We are not closing memory streams, in order to cleanup memory use rm on Memory Filesystem.
     *
     * @throws FileChangedException when the stream replaces a version that the path no longer holds
     * @throws FileExistsException when the path is already registered
     */
    public function close(): void
    {
        if ($this->registerIn === null) {
            return;
        }

        $memory = $this->registerIn;
        $this->registerIn = null;

        if ($this->replaces === null) {
            $memory->register($this->path, $this);

            return;
        }

        $memory->replace($this->path, $this, $this->replaces);
        $this->version = hash('xxh128', $this->content());
    }

    public function content(): string
    {
        fseek($this->handle, 0);

        $content = stream_get_contents($this->handle);

        if ($content === false) {
            throw new InvalidArgumentException('Failed to read memory stream content');
        }

        return $content;
    }

    public function fromResource($resource): DestinationStream
    {
        fseek($this->handle, 0, SEEK_END);
        stream_copy_to_stream($resource, $this->handle, null);

        return $this;
    }

    public function isOpen(): bool
    {
        return true;
    }

    /**
     * @param int<1, max> $length
     *
     * @return Generator<string>
     */
    public function iterate(int $length = 1): Generator
    {
        $at = 0;
        $ended = false;

        while (!$ended) {
            if (ftell($this->handle) !== $at) {
                fseek($this->handle, $at);
            }

            $string = (string) fread($this->handle, $length);
            $at += strlen($string);
            $ended = feof($this->handle);

            yield $string;
        }
    }

    public function path(): Path
    {
        return $this->path;
    }

    public function read(int $length, int $offset): string
    {
        fseek($this->handle, $offset < 0 ? max(0, ($this->size() ?? 0) + $offset) : $offset);

        return (string) fread($this->handle, $length);
    }

    /**
     * @param non-empty-string $separator
     * @param null|int<1, max> $length
     *
     * @return Generator<string>
     */
    public function readLines(string $separator = "\n", ?int $length = null): Generator
    {
        $separatorLength = strlen($separator);
        $at = 0;

        while (true) {
            if (ftell($this->handle) !== $at) {
                fseek($this->handle, min($at, $this->size() ?? 0)); // the last line may have no separator
            }

            $line = stream_get_line($this->handle, PHP_INT_MAX, $separator);

            if ($line === false) {
                break;
            }

            $at += strlen($line) + $separatorLength;

            yield $line;
        }
    }

    public function size(): ?int
    {
        $stat = fstat($this->handle);

        return $stat['size'] ?? null;
    }

    public function version(): string
    {
        return (
            $this->version ?? throw new RuntimeException(
                "read {$this->path->uri()} for its version, only replace() knows the version that it wrote",
            )
        );
    }
}
