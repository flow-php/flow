<?php

declare(strict_types=1);

namespace Flow\ClickHouse\Tests\Integration\Migrations\Store;

use DateTimeImmutable;
use DateTimeZone;
use Flow\ClickHouse\Migrations\Direction;
use Flow\ClickHouse\Migrations\Store\ClickHouseMigrationStore;
use Flow\ClickHouse\Migrations\Store\ExecutedMigration;
use Flow\ClickHouse\Migrations\Version;
use Flow\ClickHouse\Tests\Context\MigrationDatabaseContext;
use PHPUnit\Framework\TestCase;

use function iterator_to_array;

final class ClickHouseMigrationStoreTest extends TestCase
{
    protected MigrationDatabaseContext $context;

    protected function setUp(): void
    {
        $this->context = new MigrationDatabaseContext('flow_migration_store_test');
        $this->context->create();
    }

    protected function tearDown(): void
    {
        $this->context->drop();
    }

    public function test_every_state_reads_back_equal(): void
    {
        $store = new ClickHouseMigrationStore($this->context->configuration);
        $at = new DateTimeImmutable('2027-01-04 12:00:00.123456', new DateTimeZone('UTC'));
        $started = ExecutedMigration::started(Direction::UP, Version::fromString('1'), $at);
        $executed = ExecutedMigration::executed(Version::fromString('2'), $at, 877, 2);
        $failed = ExecutedMigration::failed(
            Direction::DOWN,
            Version::fromString('3'),
            $at,
            5,
            1,
            "it's a `text`\nwith \\ and ż",
        );

        static::assertFalse($store->isInitialized());
        static::assertTrue($store->executedMigrations()->isEmpty());

        $store->initialize();
        $store->initialize();

        static::assertTrue($store->isInitialized());

        $store->record($executed);
        $store->record($started);
        $store->record($failed);
        $store->record(ExecutedMigration::executed(Version::fromString('4'), $at, 1, 1));
        $store->record(ExecutedMigration::reverted(Version::fromString('4'), $at, 1, 1));

        static::assertEquals([$started, $executed, $failed], iterator_to_array($store->executedMigrations()));
        static::assertSame(
            ['1 executed', '2 started', '3 failed', '4 executed', '5 reverted'],
            $this->context->client->fetchScalar(
                "SELECT groupArray(row) FROM (SELECT concat(toString(position), ' ', state) AS row FROM flow_migrations ORDER BY position)",
            ),
        );

        $store->reset();

        static::assertTrue($store->isInitialized());
        static::assertTrue($store->executedMigrations()->isEmpty());
    }
}
