<?php

declare(strict_types=1);

namespace Flow\Documentation\Tests\Double\Shape;

abstract class Task
{
    abstract public function run(): void;

    final public function name(): string
    {
        return 'task';
    }
}
