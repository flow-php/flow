<?php

declare(strict_types=1);

namespace Flow\Parquet\Thrift;

use Flow\Parquet\Exception\RuntimeException;

class MemoryBuffer implements Transport
{
    private int $length;

    private int $position = 0;

    /**
     * Constructor. Optionally pass an initial value
     * for the buffer.
     */
    public function __construct(
        protected string $data = '',
    ) {
        $this->length = \strlen($this->data);
    }

    public function available(): int
    {
        return $this->length - $this->position;
    }

    public function close(): void {}

    public function data(): string
    {
        return $this->data;
    }

    public function isOpen(): bool
    {
        return true;
    }

    public function open(): void {}

    public function read(int $len): string
    {
        if ($len > ($this->length - $this->position)) {
            throw new RuntimeException(\sprintf(
                'Parquet data ends early: %d bytes requested, %d available, the file is truncated or corrupt',
                $len,
                $this->length - $this->position,
            ));
        }

        $ret = substr($this->data, $this->position, $len);
        $this->position += $len;

        return $ret;
    }

    public function write(string $buf): void
    {
        $this->data .= $buf;
        $this->length += \strlen($buf);
    }
}
