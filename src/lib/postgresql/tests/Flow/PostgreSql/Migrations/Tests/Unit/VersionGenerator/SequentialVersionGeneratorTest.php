<?php

declare(strict_types=1);

namespace Flow\PostgreSql\Migrations\Tests\Unit\VersionGenerator;

use DateTimeImmutable;
use Flow\PostgreSql\Migrations\ExecutedMigration;
use Flow\PostgreSql\Migrations\Repository\AvailableMigration;
use Flow\PostgreSql\Migrations\Store\ExecutedMigrations;
use Flow\PostgreSql\Migrations\Store\MigrationStore;
use Flow\PostgreSql\Migrations\Tests\Double\FakeMigrationRepository;
use Flow\PostgreSql\Migrations\Tests\Double\FakeMigrationStore;
use Flow\PostgreSql\Migrations\Tests\Double\SpyMigration;
use Flow\PostgreSql\Migrations\Version;
use Flow\PostgreSql\Migrations\VersionGenerator\SequentialVersionGenerator;
use PHPUnit\Framework\TestCase;

final class SequentialVersionGeneratorTest extends TestCase
{
    public function test_generates_first_version_when_store_is_empty(): void
    {
        $store = self::createStub(MigrationStore::class);
        $store->method('executedMigrations')->willReturn(new ExecutedMigrations());

        $generator = new SequentialVersionGenerator($store, new FakeMigrationRepository());

        static::assertSame('00001', (string) $generator->generate());
    }

    public function test_generates_version_with_custom_padding(): void
    {
        $store = self::createStub(MigrationStore::class);
        $store->method('executedMigrations')->willReturn(new ExecutedMigrations());

        $generator = new SequentialVersionGenerator($store, new FakeMigrationRepository(), 3);

        static::assertSame('001', (string) $generator->generate());
    }

    public function test_increments_from_latest_version(): void
    {
        $store = self::createStub(MigrationStore::class);
        $store
            ->method('executedMigrations')
            ->willReturn(
                new ExecutedMigrations(
                    new ExecutedMigration(Version::fromString('00001'), new DateTimeImmutable(), 100),
                    new ExecutedMigration(Version::fromString('00003'), new DateTimeImmutable(), 200),
                    new ExecutedMigration(Version::fromString('00002'), new DateTimeImmutable(), 150),
                ),
            );

        $generator = new SequentialVersionGenerator($store, new FakeMigrationRepository());

        static::assertSame('00004', (string) $generator->generate());
    }

    public function test_counts_a_migration_file_that_did_not_run(): void
    {
        static::assertSame(
            '00002',
            (string) new SequentialVersionGenerator(
                new FakeMigrationStore(),
                new FakeMigrationRepository(
                    new AvailableMigration(Version::fromString('00001'), 'first', new SpyMigration(), null),
                ),
            )->generate(),
        );
    }

    public function test_takes_the_executed_version_when_it_is_higher(): void
    {
        $store = new FakeMigrationStore();
        $store->complete(Version::fromString('00003'), 1);

        static::assertSame(
            '00004',
            (string) new SequentialVersionGenerator(
                $store,
                new FakeMigrationRepository(
                    new AvailableMigration(Version::fromString('00002'), 'first', new SpyMigration(), null),
                ),
            )->generate(),
        );
    }

    public function test_takes_the_newest_file_when_it_is_higher(): void
    {
        $store = new FakeMigrationStore();
        $store->complete(Version::fromString('00001'), 1);

        static::assertSame(
            '00006',
            (string) new SequentialVersionGenerator(
                $store,
                new FakeMigrationRepository(
                    new AvailableMigration(Version::fromString('00005'), 'first', new SpyMigration(), null),
                ),
            )->generate(),
        );
    }
}
