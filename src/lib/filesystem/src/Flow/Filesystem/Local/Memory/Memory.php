<?php

declare(strict_types=1);

namespace Flow\Filesystem\Local\Memory;

use DateTimeImmutable;
use Flow\Filesystem\Exception\FileChangedException;
use Flow\Filesystem\Exception\FileExistsException;
use Flow\Filesystem\Exception\InvalidArgumentException;
use Flow\Filesystem\Path;
use php_user_filter;

use function array_key_exists;
use function array_values;
use function Flow\Types\DSL\type_string;
use function hash;
use function in_array;
use function mb_strtolower;

final class Memory
{
    /**
     * @var array<string, \DateTimeImmutable>
     */
    private array $modifiedAt = [];

    /**
     * @var array<string, Path>
     */
    private array $paths = [];

    /**
     * @var array<string, MemoryStream>
     */
    private array $streams = [];

    public function __construct(
        private readonly ?php_user_filter $filter = null,
    ) {}

    public function __destruct()
    {
        foreach ($this->streams as $stream) {
            $stream->close();
        }
    }

    public function close(Path $path): void
    {
        if (array_key_exists($path->uri(), $this->streams)) {
            unset($this->streams[$path->uri()], $this->paths[$path->uri()], $this->modifiedAt[$path->uri()]);
        }
    }

    public function exclusive(Path $path): MemoryStream
    {
        return new MemoryStream($this->openHandle($path), $path, $this);
    }

    public function for(Path $path): MemoryStream
    {
        if (!array_key_exists($path->uri(), $this->streams)) {
            $this->register($path, new MemoryStream($this->openHandle($path), $path));
        }

        return $this->streams[$path->uri()];
    }

    public function has(Path $path): bool
    {
        return array_key_exists($path->uri(), $this->streams);
    }

    public function lastModifiedAt(Path $path): ?DateTimeImmutable
    {
        return $this->modifiedAt[$path->uri()] ?? null;
    }

    /**
     * @return array<Path>
     */
    public function paths(): array
    {
        return array_values($this->paths);
    }

    public function size(Path $path): ?int
    {
        return array_key_exists($path->uri(), $this->streams) ? $this->streams[$path->uri()]->size() : null;
    }

    /**
     * @throws FileExistsException when the path is already registered
     */
    public function register(Path $path, MemoryStream $stream): void
    {
        if ($this->has($path)) {
            throw new FileExistsException('File already exists: ' . $path->uri());
        }

        $this->streams[$path->uri()] = $stream;
        $this->paths[$path->uri()] = $path;
        $this->modifiedAt[$path->uri()] = new DateTimeImmutable();
    }

    /**
     * @throws FileChangedException when the path no longer holds the version, or is gone
     */
    public function replace(Path $path, MemoryStream $stream, string $version): void
    {
        if (!$this->has($path) || hash('xxh128', $this->streams[$path->uri()]->content()) !== $version) {
            throw new FileChangedException('File changed since it was read: ' . $path->uri());
        }

        $this->close($path);
        $this->register($path, $stream);
    }

    public function replacing(Path $path, string $version): MemoryStream
    {
        return new MemoryStream($this->openHandle($path), $path, $this, $version);
    }

    /**
     * @return resource
     */
    private function openHandle(Path $path)
    {
        $outputStream = mb_strtolower(type_string()->cast($path->getOption('stream', 'temp')));

        if (!in_array($outputStream, ['temp', 'memory'], true)) {
            throw new InvalidArgumentException('Invalid memory stream, allowed values are "temp" and "memory", given: '
            . $outputStream);
        }

        $handle = fopen('php://' . $outputStream, 'wb');

        if ($this->filter !== null) {
            stream_filter_register($outputStream, $this->filter::class);
            stream_filter_append($handle, $this->filter::class);
        }

        return $handle;
    }
}
