<?php

declare(strict_types=1);

namespace Flow\Documentation\Tests\Double\Shape;

final readonly class Settings
{
    public const int LIMIT = 10;

    public function __construct(
        public string $name,
        private int $size = 0,
    ) {}

    public function size(): int
    {
        return $this->size;
    }
}
