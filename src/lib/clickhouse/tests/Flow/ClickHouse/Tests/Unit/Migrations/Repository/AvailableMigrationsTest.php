<?php

declare(strict_types=1);

namespace Flow\ClickHouse\Tests\Unit\Migrations\Repository;

use Flow\ClickHouse\Exception\MigrationException;
use Flow\ClickHouse\Migrations\Repository\AvailableMigrations;
use Flow\ClickHouse\Migrations\Version;
use Flow\ClickHouse\Tests\Mother\AvailableMigrationMother;
use PHPUnit\Framework\TestCase;

use function iterator_to_array;

final class AvailableMigrationsTest extends TestCase
{
    public function test_empty_collection(): void
    {
        $migrations = new AvailableMigrations();

        static::assertCount(0, $migrations);
        static::assertTrue($migrations->isEmpty());
        static::assertNull($migrations->first());
        static::assertNull($migrations->last());
        static::assertFalse($migrations->has(Version::fromString('1')));
    }

    public function test_get_of_a_version_that_does_not_exist(): void
    {
        $this->expectExceptionObject(new MigrationException('Migration version "1" not found.'));

        new AvailableMigrations()->get(Version::fromString('1'));
    }

    public function test_versions_of_digits_are_sorted_as_numbers(): void
    {
        $first = AvailableMigrationMother::withStatements('99999');
        $second = AvailableMigrationMother::withStatements('100000');
        $third = AvailableMigrationMother::withStatements('20270104120000');

        static::assertSame(
            [$first, $second, $third],
            iterator_to_array(new AvailableMigrations($third, $second, $first)),
        );
    }

    public function test_migrations_are_sorted_by_version(): void
    {
        $first = AvailableMigrationMother::withStatements('1');
        $second = AvailableMigrationMother::withStatements('2');
        $third = AvailableMigrationMother::withStatements('3');
        $migrations = new AvailableMigrations($third, $first, $second);

        static::assertCount(3, $migrations);
        static::assertFalse($migrations->isEmpty());
        static::assertSame([$first, $second, $third], iterator_to_array($migrations));
        static::assertSame($first, $migrations->first());
        static::assertSame($third, $migrations->last());
        static::assertSame($second, $migrations->get(Version::fromString('2')));
        static::assertTrue($migrations->has(Version::fromString('2')));
        static::assertFalse($migrations->has(Version::fromString('4')));
        static::assertSame([$third], iterator_to_array($migrations->after(Version::fromString('2'))));
        static::assertSame([$first, $second], iterator_to_array($migrations->upTo(Version::fromString('2'))));
        static::assertTrue($migrations->after(Version::fromString('3'))->isEmpty());
        static::assertTrue($migrations->upTo(Version::fromString('0'))->isEmpty());
    }
}
