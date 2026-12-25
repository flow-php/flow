<?php

declare(strict_types=1);

namespace Flow\ClickHouse\Migrations\Lock;

use Flow\ClickHouse\Exception\MigrationException;

interface MigrationLock
{
    /**
     * @throws MigrationException
     *
     * @return bool false if another run holds the lock. A held lock never throws
     */
    public function acquire(string $name): bool;

    /**
     * @return null|string who holds the lock and how to free it, null if the lock does not know
     */
    public function holder(string $name): ?string;

    /**
     * @throws MigrationException
     */
    public function release(string $name): void;
}
