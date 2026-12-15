<?php

declare(strict_types=1);

namespace Flow\Parquet\Thrift;

use Flow\Parquet\Exception\RuntimeException;

final class PhpFileStream implements Transport
{
    // fread() allocates the requested length before it reads, so a corrupt length must never reach it whole
    private const READ_CHUNK_BYTES = 65536;

    /**
     * @var resource|null
     */
    private $stream;

    /**
     * @param resource $resource
     *
     * @throws RuntimeException
     */
    public function __construct($resource)
    {
        if (!\is_resource($resource)) {
            throw new RuntimeException('Expecting open stream resource');
        }

        $this->stream = $resource;
    }

    public function available(): int
    {
        if ($this->stream === null) {
            throw new RuntimeException('Parquet stream is closed');
        }

        $stat = \fstat($this->stream);
        $position = \ftell($this->stream);

        if ($stat === false || $position === false) {
            throw new RuntimeException('Parquet stream cannot measure its remaining bytes');
        }

        return $stat['size'] - $position;
    }

    public function close(): void
    {
        if ($this->stream !== null) {
            @\fclose($this->stream);
            $this->stream = null;
        }
    }

    public function flush(): void
    {
        if ($this->stream !== null) {
            @\fflush($this->stream);
        }
    }

    public function isOpen(): bool
    {
        return \is_resource($this->stream);
    }

    public function open(): void
    {
        if (!\is_resource($this->stream)) {
            throw new RuntimeException('Parquet stream could not be opened, it is not a resource');
        }
    }

    public function read(int $len): string
    {
        if ($this->stream === null) {
            throw new RuntimeException('Parquet stream is closed');
        }

        $data = '';

        while (\strlen($data) < $len) {
            $chunk = @\fread($this->stream, \min($len - \strlen($data), self::READ_CHUNK_BYTES));

            if ($chunk === false || $chunk === '') {
                throw new RuntimeException(\sprintf(
                    'Parquet data ends early: %d bytes requested, %d available, the file is truncated or corrupt',
                    $len,
                    \strlen($data),
                ));
            }

            $data .= $chunk;
        }

        return $data;
    }

    public function write(string $buf): void
    {
        if ($this->stream === null) {
            throw new RuntimeException('Parquet stream is closed');
        }

        while ($buf !== '') {
            $got = @\fwrite($this->stream, $buf);

            if ($got === 0 || $got === false) {
                throw new RuntimeException('Parquet stream could not write ' . \strlen($buf) . ' bytes');
            }

            $buf = \substr($buf, $got);
        }
    }
}
