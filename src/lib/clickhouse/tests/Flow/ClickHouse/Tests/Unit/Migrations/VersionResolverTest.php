<?php

declare(strict_types=1);

namespace Flow\ClickHouse\Tests\Unit\Migrations;

use DateTimeImmutable;
use Flow\ClickHouse\Exception\MigrationException;
use Flow\ClickHouse\Migrations\Store\ExecutedMigration;
use Flow\ClickHouse\Migrations\Version;
use Flow\ClickHouse\Migrations\VersionAlias;
use Flow\ClickHouse\Migrations\VersionResolver;
use Flow\ClickHouse\Tests\Double\FakeMigrationRepository;
use Flow\ClickHouse\Tests\Double\FakeMigrationStore;
use Flow\ClickHouse\Tests\Mother\AvailableMigrationMother;
use PHPUnit\Framework\Attributes\TestWith;
use PHPUnit\Framework\TestCase;

final class VersionResolverTest extends TestCase
{
    /**
     * @param list<string> $executed
     */
    #[TestWith(['first', [], '1'])]
    #[TestWith([VersionAlias::FIRST, [], '1'])]
    #[TestWith(['latest', [], '3'])]
    #[TestWith(['next', [], '1'])]
    #[TestWith(['next', ['1'], '2'])]
    #[TestWith([VersionAlias::NEXT, ['1', '2'], '3'])]
    #[TestWith(['prev', ['1'], '0'])]
    #[TestWith(['prev', ['1', '2'], '1'])]
    #[TestWith(['20270104120000', [], '20270104120000'])]
    public function test_resolve(string|VersionAlias $alias, array $executed, string $expected): void
    {
        $store = new FakeMigrationStore();

        foreach ($executed as $version) {
            $store->record(ExecutedMigration::executed(Version::fromString($version), new DateTimeImmutable(), 1, 1));
        }

        static::assertSame(
            $expected,
            (string) new VersionResolver(
                new FakeMigrationRepository(
                    AvailableMigrationMother::withStatements('1'),
                    AvailableMigrationMother::withStatements('2'),
                    AvailableMigrationMother::withStatements('3'),
                ),
                $store,
            )->resolve($alias),
        );
    }

    #[TestWith(['first'])]
    #[TestWith(['latest'])]
    #[TestWith(['next'])]
    #[TestWith(['prev'])]
    public function test_resolve_without_a_migration(string $alias): void
    {
        $this->expectExceptionObject(new MigrationException('Migration version "' . $alias . '" not found.'));

        new VersionResolver(new FakeMigrationRepository(), new FakeMigrationStore())->resolve($alias);
    }

    public function test_resolve_next_after_the_last_one(): void
    {
        $store = new FakeMigrationStore();
        $store->record(ExecutedMigration::executed(Version::fromString('1'), new DateTimeImmutable(), 1, 1));

        $this->expectExceptionObject(new MigrationException('Migration version "next" not found.'));

        new VersionResolver(
            new FakeMigrationRepository(AvailableMigrationMother::withStatements('1')),
            $store,
        )->resolve('next');
    }
}
