<?php

declare(strict_types=1);

namespace Flow\ClickHouse\Tests\Unit\Migrations\Lock;

use Flow\ClickHouse\Migrations\Lock\NoMigrationLock;
use PHPUnit\Framework\TestCase;

final class NoMigrationLockTest extends TestCase
{
    public function test_lock_is_always_free(): void
    {
        $lock = new NoMigrationLock();

        static::assertTrue($lock->acquire('shop.flow_migrations'));
        static::assertTrue($lock->acquire('shop.flow_migrations'));
        static::assertNull($lock->holder('shop.flow_migrations'));

        $lock->release('shop.flow_migrations');
    }
}
