<?php

declare(strict_types=1);

namespace Flow\ClickHouse\Tests\Double;

use ArrayObject;
use Flow\ClickHouse\Migrations\Lock\MigrationLock;
use Throwable;

final class SpyMigrationLock implements MigrationLock
{
    public ?Throwable $acquireFailure = null;

    public bool $acquired = true;

    public ?string $holder = null;

    public ?Throwable $releaseFailure = null;

    /**
     * @param ArrayObject<int, string> $calls
     */
    public function __construct(
        private readonly ArrayObject $calls,
    ) {}

    public function acquire(string $name): bool
    {
        $this->calls->append('acquire ' . $name);

        if ($this->acquireFailure !== null) {
            throw $this->acquireFailure;
        }

        return $this->acquired;
    }

    public function holder(string $name): ?string
    {
        $this->calls->append('holder ' . $name);

        return $this->holder;
    }

    public function release(string $name): void
    {
        $this->calls->append('release ' . $name);

        if ($this->releaseFailure !== null) {
            throw $this->releaseFailure;
        }
    }
}
