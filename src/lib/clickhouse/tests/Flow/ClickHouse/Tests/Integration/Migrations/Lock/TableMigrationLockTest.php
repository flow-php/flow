<?php

declare(strict_types=1);

namespace Flow\ClickHouse\Tests\Integration\Migrations\Lock;

use Flow\ClickHouse\Exception\MigrationException;
use Flow\ClickHouse\Migrations\Lock\TableMigrationLock;
use Flow\ClickHouse\Tests\Context\MigrationDatabaseContext;
use PHPUnit\Framework\TestCase;

use function getmypid;

final class TableMigrationLockTest extends TestCase
{
    private const string NAME = 'flow_migration_lock_test.flow_migrations';

    protected MigrationDatabaseContext $context;

    protected function setUp(): void
    {
        $this->context = new MigrationDatabaseContext('flow_migration_lock_test');
        $this->context->create();
    }

    protected function tearDown(): void
    {
        $this->context->drop();
    }

    public function test_second_lock_waits_for_the_release_of_the_first(): void
    {
        $first = new TableMigrationLock($this->context->client);
        $second = new TableMigrationLock($this->context->client);

        static::assertTrue($first->acquire(self::NAME));
        static::assertFalse($second->acquire(self::NAME));
        static::assertStringContainsString(
            ', process ' . (string) getmypid() . ', since ',
            (string) $second->holder(self::NAME),
        );
        static::assertStringEndsWith(
            ' UTC. If it does not run any more: DROP TABLE `flow_migration_lock_test`.`flow_migrations_lock`.',
            (string) $second->holder(self::NAME),
        );

        try {
            $second->release(self::NAME);
            static::fail('The second lock released the first one.');
        } catch (MigrationException) {
            static::assertSame(['flow_migrations_lock'], $this->context->tables());
        }

        $first->release(self::NAME);

        static::assertNull($second->holder(self::NAME));
        static::assertTrue($second->acquire(self::NAME));

        $second->release(self::NAME);

        static::assertSame([], $this->context->tables());
    }
}
