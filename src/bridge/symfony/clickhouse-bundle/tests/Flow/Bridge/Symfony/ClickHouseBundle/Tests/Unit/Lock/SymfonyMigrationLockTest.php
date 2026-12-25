<?php

declare(strict_types=1);

namespace Flow\Bridge\Symfony\ClickHouseBundle\Tests\Unit\Lock;

use Flow\Bridge\Symfony\ClickHouseBundle\Lock\SymfonyMigrationLock;
use Flow\Bridge\Symfony\ClickHouseBundle\Tests\Double\ForgetfulLockStore;
use Flow\ClickHouse\Exception\MigrationException;
use PHPUnit\Framework\TestCase;
use Symfony\Component\Lock\LockFactory;
use Symfony\Component\Lock\Store\InMemoryStore;

final class SymfonyMigrationLockTest extends TestCase
{
    private const string EXPIRED = 'The migration lock "shop.flow_migrations" expired before the migrations finished. Raise flow_clickhouse.migrations.lock.ttl above the duration of the longest migration run.';

    public function test_acquire_and_release(): void
    {
        $lock = new SymfonyMigrationLock(new LockFactory(new InMemoryStore()));

        static::assertTrue($lock->acquire('shop.flow_migrations'));

        $lock->release('shop.flow_migrations');

        static::assertTrue($lock->acquire('shop.flow_migrations'));
    }

    public function test_holder_is_not_known(): void
    {
        $lock = new SymfonyMigrationLock(new LockFactory(new InMemoryStore()));

        static::assertTrue($lock->acquire('shop.flow_migrations'));
        static::assertNull($lock->holder('shop.flow_migrations'));
    }

    public function test_release_of_an_expired_lock_throws(): void
    {
        $store = new ForgetfulLockStore();
        $lock = new SymfonyMigrationLock(new LockFactory($store));

        static::assertTrue($lock->acquire('shop.flow_migrations'));

        $store->exists = false;

        $this->expectException(MigrationException::class);
        $this->expectExceptionMessageIs(self::EXPIRED);

        $lock->release('shop.flow_migrations');
    }

    public function test_release_without_acquire_throws(): void
    {
        $this->expectException(MigrationException::class);
        $this->expectExceptionMessageIs(self::EXPIRED);

        new SymfonyMigrationLock(new LockFactory(new InMemoryStore()))->release('shop.flow_migrations');
    }

    public function test_second_lock_on_the_same_store_acquires_after_release(): void
    {
        $factory = new LockFactory(new InMemoryStore());
        $first = new SymfonyMigrationLock($factory);
        $second = new SymfonyMigrationLock($factory);

        static::assertTrue($first->acquire('shop.flow_migrations'));
        static::assertFalse($second->acquire('shop.flow_migrations'));

        $first->release('shop.flow_migrations');

        static::assertTrue($second->acquire('shop.flow_migrations'));
    }
}
