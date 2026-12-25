<?php

declare(strict_types=1);

namespace Flow\ClickHouse\Tests\Unit\Exception;

use Flow\ClickHouse\Exception\MigrationException;
use Flow\ClickHouse\Exception\MigrationLockedException;
use PHPUnit\Framework\TestCase;

final class MigrationLockedExceptionTest extends TestCase
{
    public function test_with_a_holder(): void
    {
        $exception = MigrationLockedException::heldBy(
            'shop.flow_migrations',
            'web-1, process 4711, since 2027-01-04 12:00:00 UTC. If it does not run any more: DROP TABLE `shop`.`flow_migrations_lock`.',
        );

        static::assertInstanceOf(MigrationException::class, $exception);
        static::assertSame(
            'Another process holds the migration lock: web-1, process 4711, since 2027-01-04 12:00:00 UTC. If it does not run any more: DROP TABLE `shop`.`flow_migrations_lock`.',
            $exception->getMessage(),
        );
    }

    public function test_without_a_holder(): void
    {
        static::assertSame(
            'Another process holds the migration lock "shop.flow_migrations". Run the command again when it finishes.',
            MigrationLockedException::heldBy('shop.flow_migrations', null)->getMessage(),
        );
    }
}
