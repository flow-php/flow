<?php

declare(strict_types=1);

namespace Flow\Documentation\Tests\Double\Shape;

use Stringable;

class Callback implements Stringable
{
    public function __construct(
        private readonly int $value = 1,
    ) {}

    public function __invoke(): int
    {
        return $this->value;
    }

    public function __toString(): string
    {
        return (string) $this->value;
    }
}
