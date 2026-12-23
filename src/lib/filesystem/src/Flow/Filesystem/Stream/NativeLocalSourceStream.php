<?php

declare(strict_types=1);

namespace Flow\Filesystem\Stream;

use Flow\Filesystem\Exception\InvalidArgumentException;
use Flow\Filesystem\Exception\RuntimeException;
use Flow\Filesystem\Path;
use Flow\Filesystem\SourceStream;
use Generator;

use function fclose;
use function feof;
use function Flow\Types\DSL\type_non_empty_string;
use function fopen;
use function fread;
use function fseek;
use function fstat;
use function gettype;
use function hash;
use function hash_final;
use function hash_init;
use function hash_update_stream;
use function is_resource;
use function stream_get_contents;
use function stream_get_line;

use const PHP_INT_MAX;
use const SEEK_END;
use const SEEK_SET;

final class NativeLocalSourceStream implements SourceStream
{
    /**
     * @var null|closed-resource|resource
     */
    private $handle;

    private ?string $content = null;

    private bool $read = false;

    /**
     * @var null|non-empty-string
     */
    private ?string $version = null;

    /**
     * @param Path $path
     * @param resource $handle
     */
    public function __construct(
        private readonly Path $path,
        $handle,
    ) {
        if (!is_resource($handle)) {
            throw new InvalidArgumentException('SourceStream expects resource type, given: ' . gettype($handle));
        }

        $this->handle = $handle;
    }

    public static function open(Path $path): self
    {
        // the exception below reports the failure; fopen()'s own warning would report it a second time
        $resource = @fopen($path->path(), 'rb', false, $path->context()->resource());

        if ($resource === false) {
            throw new RuntimeException("Cannot open file: {$path->uri()}");
        }

        return new self($path, $resource);
    }

    public function close(): void
    {
        if (!is_resource($this->handle)) {
            $this->handle = null;

            return;
        }

        fclose($this->handle());
        $this->handle = null;
    }

    public function content(): string
    {
        if (!$this->isOpen()) {
            throw new RuntimeException('Cannot read from closed stream');
        }

        fseek($this->handle(), 0);

        $content = stream_get_contents($this->handle());

        if ($content === false) {
            throw new RuntimeException("Cannot read file content: {$this->path->uri()}");
        }

        if (!$this->read) {
            $this->content ??= $content;
        }

        return $content;
    }

    public function isOpen(): bool
    {
        return is_resource($this->handle);
    }

    /**
     * @param int<1, max> $length
     *
     * @return \Generator<string>
     */
    public function iterate(int $length = 1): Generator
    {
        if (!$this->isOpen()) {
            throw new RuntimeException('Cannot read from closed stream');
        }

        $this->read = true;
        $handle = $this->handle();

        fseek($handle, 0);

        while (!feof($handle)) {
            $string = fread($handle, $length);

            if ($string === false) {
                break;
            }

            yield $string;

            // close() can run while the consumer holds the generator, and feof() on the dead handle is a TypeError
            if (!$this->isOpen()) {
                throw new RuntimeException('Cannot read from closed stream');
            }
        }
    }

    public function path(): Path
    {
        return $this->path;
    }

    public function read(int $length, int $offset): string
    {
        if (!$this->isOpen()) {
            throw new RuntimeException('Cannot read from closed stream');
        }

        $this->read = true;

        fseek($this->handle(), $offset, $offset < 0 ? SEEK_END : SEEK_SET);

        $result = fread($this->handle(), $length);

        return $result === false ? '' : $result;
    }

    /**
     * @param ?int<1, max> $length
     *
     * @return \Generator<string>
     */
    public function readLines(string $separator = "\n", ?int $length = null): Generator
    {
        if (!$this->isOpen()) {
            throw new RuntimeException('Cannot read from closed stream');
        }

        $this->read = true;
        $handle = $this->handle();

        fseek($handle, 0);

        while (!feof($handle)) {
            $line = stream_get_line($handle, PHP_INT_MAX, $separator);

            if ($line === false) {
                break;
            }

            yield $line;

            // close() can run while the consumer holds the generator, and feof() on the dead handle is a TypeError
            if (!$this->isOpen()) {
                throw new RuntimeException('Cannot read from closed stream');
            }
        }
    }

    /**
     * The size of the open file: a stat of the handle, not of the path, which after a rename-over names another file.
     */
    public function size(): int
    {
        $size = fstat($this->handle())['size'] ?? false;

        if ($size === false) {
            throw new RuntimeException("Cannot get file size: {$this->path->uri()}");
        }

        return $size;
    }

    public function version(): string
    {
        if ($this->version === null && $this->content === null && $this->read) {
            throw new RuntimeException("Call version() before you read {$this->path->uri()} in parts");
        }

        return $this->version ??= $this->content === null ? $this->hashHandle() : hash('xxh128', $this->content);
    }

    /**
     * @return resource
     */
    private function handle()
    {
        if (!$this->isOpen() || $this->handle === null) {
            throw new RuntimeException('Cannot read from closed stream');
        }

        return $this->handle;
    }

    /**
     * @return non-empty-string
     */
    private function hashHandle(): string
    {
        fseek($this->handle(), 0);
        $hash = hash_init('xxh128');
        hash_update_stream($hash, $this->handle());

        return type_non_empty_string()->assert(hash_final($hash));
    }
}
