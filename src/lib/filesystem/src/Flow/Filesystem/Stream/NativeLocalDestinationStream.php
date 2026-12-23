<?php

declare(strict_types=1);

namespace Flow\Filesystem\Stream;

use Flow\Filesystem\DestinationStream;
use Flow\Filesystem\Exception\FileChangedException;
use Flow\Filesystem\Exception\FileExistsException;
use Flow\Filesystem\Exception\InvalidArgumentException;
use Flow\Filesystem\Exception\RuntimeException;
use Flow\Filesystem\Path;

use function clearstatcache;
use function error_get_last;
use function fclose;
use function file_exists;
use function flock;
use function Flow\Types\DSL\type_non_empty_string;
use function fopen;
use function fseek;
use function fstat;
use function fwrite;
use function getmypid;
use function gettype;
use function hash_file;
use function hash_final;
use function hash_init;
use function hash_update_stream;
use function is_resource;
use function link;
use function rename;
use function rewind;
use function stat;
use function stream_copy_to_stream;
use function stream_get_meta_data;
use function strlen;
use function unlink;

use const LOCK_EX;
use const LOCK_NB;
use const PHP_OS_FAMILY;
use const SEEK_END;

final class NativeLocalDestinationStream implements DestinationStream
{
    /**
     * @var null|closed-resource|resource
     */
    private $handle;

    private ?int $pid = null;

    private ?string $replaces = null;

    private ?Path $target = null;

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
            throw new InvalidArgumentException('DestinationStream expects resource type, given: ' . gettype($handle));
        }

        $this->handle = $handle;
    }

    public function __destruct()
    {
        // a forked child must not remove the file of its parent
        if ($this->target === null || !is_resource($this->handle) || $this->pid !== getmypid()) {
            return;
        }

        fclose($this->handle);
        $this->handle = null;
        @unlink($this->path->path());
    }

    public static function openAppend(Path $path): self
    {
        $resource = fopen($path->path(), 'ab', false, $path->context()->resource());

        if ($resource === false) {
            throw new RuntimeException("Cannot open file: {$path->uri()}");
        }

        return new self($path, $resource);
    }

    public static function openBlank(Path $path): self
    {
        $resource = fopen($path->path(), 'wb', false, $path->context()->resource());

        if ($resource === false) {
            throw new RuntimeException("Cannot open file: {$path->uri()}");
        }

        return new self($path, $resource);
    }

    public static function openExclusive(Path $path, Path $temporary): self
    {
        $stream = self::openBlank($temporary);
        $stream->target = $path;
        $stream->pid = getmypid() ?: null;

        return $stream;
    }

    /**
     * @throws RuntimeException on Windows
     */
    public static function openReplacing(
        Path $target,
        Path $temporary,
        string $version,
        string $platform = PHP_OS_FAMILY,
    ): self {
        if ($platform === 'Windows') {
            throw new RuntimeException(
                'replace() is not supported on Windows, the local filesystem cannot guarantee it there',
            );
        }

        $stream = self::openBlank($temporary);
        $stream->target = $target;
        $stream->pid = getmypid() ?: null;
        $stream->replaces = $version;

        return $stream;
    }

    public function append(string $data): self
    {
        if (!$this->isOpen()) {
            throw new RuntimeException('Cannot write to closed stream');
        }

        fseek($this->handle(), 0, SEEK_END);

        $written = fwrite($this->handle(), $data);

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
     * @throws FileChangedException when the stream replaces a version that the target no longer holds
     * @throws FileExistsException when the stream is exclusive and the target exists
     */
    public function close(): void
    {
        if (!is_resource($this->handle)) {
            $this->handle = null;

            return;
        }

        fclose($this->handle());
        $this->handle = null;

        if ($this->target === null) {
            return;
        }

        if ($this->replaces !== null) {
            $this->commit($this->target, $this->replaces);

            return;
        }

        $linked = @link($this->path->path(), $this->target->path());
        $error = error_get_last()['message'] ?? '';

        unlink($this->path->path());

        if ($linked) {
            return;
        }

        if (file_exists($this->target->path())) {
            throw new FileExistsException('File already exists: ' . $this->target->uri());
        }

        throw new RuntimeException("File {$this->target->uri()} was not created: {$error}");
    }

    /**
     * @param resource $resource
     */
    public function fromResource($resource): self
    {
        if (!is_resource($resource)) {
            throw new InvalidArgumentException(
                'DestinationStream::fromResource expects resource type, given: ' . gettype($resource),
            );
        }

        if (!$this->isOpen()) {
            throw new RuntimeException('Cannot write to closed stream');
        }

        $meta = stream_get_meta_data($resource);

        if ($meta['seekable']) {
            rewind($resource);
        }

        stream_copy_to_stream($resource, $this->handle(), null);

        return $this;
    }

    public function isOpen(): bool
    {
        return is_resource($this->handle);
    }

    public function path(): Path
    {
        return $this->target ?? $this->path;
    }

    public function version(): string
    {
        return (
            $this->version ?? throw new RuntimeException(
                "read {$this->path()->uri()} for its version, only replace() knows the version that it wrote",
            )
        );
    }

    /**
     * @param resource $handle
     */
    private static function isNamedBy($handle, Path $path): bool
    {
        clearstatcache(true, $path->path());
        $named = @stat($path->path());
        $opened = fstat($handle);

        return (
            $named !== false
            && $opened !== false
            && $named['ino'] === $opened['ino']
            && $named['dev'] === $opened['dev']
        );
    }

    /**
     * @throws FileChangedException when the path is gone, or another replace() holds its lock
     * @throws RuntimeException when the file cannot be opened or locked
     *
     * @return resource
     */
    private static function lock(Path $path)
    {
        while (true) {
            $handle = @fopen($path->path(), 'r+b', false, $path->context()->resource());

            if ($handle === false) {
                clearstatcache(true, $path->path());

                throw file_exists($path->path())
                    ? new RuntimeException("Cannot open file: {$path->uri()}")
                    : new FileChangedException('File changed since it was read: ' . $path->uri());
            }

            if (!flock($handle, LOCK_EX | LOCK_NB, $wouldBlock)) {
                fclose($handle);

                throw $wouldBlock === 1
                    ? new FileChangedException('File changed since it was read: ' . $path->uri())
                    : new RuntimeException(
                        "flock() failed on {$path->uri()}, replace() needs a mount that supports it",
                    );
            }

            if (self::isNamedBy($handle, $path)) {
                return $handle;
            }

            fclose($handle);
        }
    }

    /**
     * @throws FileChangedException
     * @throws RuntimeException
     */
    private function commit(Path $target, string $replaces): void
    {
        $current = null;

        try {
            $written = hash_file('xxh128', $this->path->path());

            if ($written === false) {
                throw new RuntimeException("Cannot read file content: {$this->path->uri()}");
            }

            $current = self::lock($target);
            $hash = hash_init('xxh128');
            hash_update_stream($hash, $current);

            if (hash_final($hash) !== $replaces) {
                throw new FileChangedException('File changed since it was read: ' . $target->uri());
            }

            if (!@rename($this->path->path(), $target->path())) {
                throw new RuntimeException("File {$target->uri()} was not replaced");
            }

            $this->version = type_non_empty_string()->assert($written);
        } finally {
            if ($current !== null) {
                fclose($current);
            }

            if (file_exists($this->path->path())) {
                unlink($this->path->path());
            }
        }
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
}
