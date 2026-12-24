<?php

declare(strict_types=1);

namespace Flow\Filesystem\Bridge\SFTP;

use Flow\Filesystem\Exception\RuntimeException;
use Flow\Filesystem\Path;
use Flow\Filesystem\SourceStream;
use Flow\Filesystem\Stream\RangeSourceStream;
use Generator;
use phpseclib4\Exception\BaseException;
use phpseclib4\Exception\FileSystemException;
use phpseclib4\Net\SFTP;

use function Flow\Types\DSL\type_integer;
use function Flow\Types\DSL\type_string;
use function intdiv;
use function max;
use function strlen;
use function substr;

final class SFTPSourceStream implements SourceStream
{
    private readonly string $remotePath;

    private ?int $size = null;

    public function __construct(
        private readonly Path $path,
        private readonly SFTP $sftp,
        private readonly Options $options = new Options(),
    ) {
        $this->remotePath = $path->path();
    }

    public function close(): void {}

    public function content(): string
    {
        try {
            $content = $this->sftp->get($this->remotePath);
        } catch (FileSystemException $e) {
            throw new RuntimeException('Could not read ' . $this->remotePath, previous: $e);
        } catch (BaseException) {
            throw new RuntimeException('SFTP session is no longer usable, cannot read ' . $this->remotePath);
        }

        return type_string()->assert($content);
    }

    public function isOpen(): bool
    {
        return true;
    }

    /**
     * @param int<1, max> $length
     * @return Generator<int, string>
     */
    public function iterate(int $length = 1): Generator
    {
        $size = $this->size() ?? 0;
        $rangeLength = $length * max(1, intdiv($this->options->readChunkSize(), $length));

        for ($offset = 0; $offset < $size; $offset += $rangeLength) {
            $range = $this->read($rangeLength, $offset);

            for ($position = 0, $rangeSize = strlen($range); $position < $rangeSize; $position += $length) {
                yield substr($range, $position, $length);
            }
        }
    }

    public function path(): Path
    {
        return $this->path;
    }

    public function read(int $length, int $offset): string
    {
        if ($offset < 0) {
            $offset = max(0, ($this->size() ?? 0) + $offset);
        }

        try {
            $content = $this->sftp->get($this->remotePath, null, $offset, $length);
        } catch (FileSystemException $e) {
            throw new RuntimeException('Could not read ' . $this->remotePath, previous: $e);
        } catch (BaseException) {
            throw new RuntimeException('SFTP session is no longer usable, cannot read ' . $this->remotePath);
        }

        return type_string()->assert($content);
    }

    /**
     * @param null|int<1, max> $length
     * @return Generator<int, string>
     */
    public function readLines(string $separator = "\n", ?int $length = null): Generator
    {
        foreach (new RangeSourceStream($this, 0, $this->size() ?? 0)->readLines(
            $separator,
            $length ?? $this->options->readChunkSize(),
        ) as $line) {
            yield $line;
        }
    }

    public function size(): ?int
    {
        if ($this->size === null) {
            try {
                $filesize = $this->sftp->filesize($this->remotePath);
            } catch (FileSystemException) {
                return null;
            }

            $this->size = type_integer()->assert($filesize);
        }

        return $this->size;
    }

    public function version(): string
    {
        throw new RuntimeException("{$this->path->uri()} has no version, its filesystem does not support replace()");
    }
}
