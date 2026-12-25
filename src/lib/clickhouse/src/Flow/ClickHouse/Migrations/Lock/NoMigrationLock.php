<?php

declare(strict_types=1);

namespace Flow\ClickHouse\Migrations\Lock;

final readonly class NoMigrationLock implements MigrationLock
{
    public function acquire(string $name): bool
    {
        return true;
    }

    public function holder(string $name): ?string
    {
        return null;
    }

    public function release(string $name): void {}
}
