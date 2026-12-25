<?php

declare(strict_types=1);

namespace Flow\ClickHouse\Tests\Unit\Migrations\Store;

use DateTimeImmutable;
use Flow\ClickHouse\Exception\MigrationException;
use Flow\ClickHouse\Migrations\Direction;
use Flow\ClickHouse\Migrations\Store\ExecutedMigration;
use Flow\ClickHouse\Migrations\Store\ExecutedMigrations;
use Flow\ClickHouse\Migrations\Version;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;

use function iterator_to_array;

final class ExecutedMigrationsTest extends TestCase
{
    /**
     * @return iterable<string, array{list<ExecutedMigration>, null|ExecutedMigration}>
     */
    public static function rows_of_one_version(): iterable
    {
        $version = Version::fromString('20270104120000');
        $at = new DateTimeImmutable('2027-01-04 12:00:00 UTC');
        $started = ExecutedMigration::started(Direction::UP, $version, $at);
        $executed = ExecutedMigration::executed($version, $at, 10, 2);
        $failed = ExecutedMigration::failed(Direction::UP, $version, $at, 10, 1, 'code 60');
        $reverted = ExecutedMigration::reverted($version, $at, 10, 2);
        $executedAgain = ExecutedMigration::executed($version, $at, 20, 3);

        yield 'started' => [[$started], $started];
        yield 'executed' => [[$started, $executed], $executed];
        yield 'failed' => [[$started, $failed], $failed];
        yield 'reverted' => [[$started, $executed, $started, $reverted], null];
        yield 'executed again' => [
            [$started, $executed, $started, $reverted, $started, $executedAgain],
            $executedAgain,
        ];
    }

    public function test_empty_collection(): void
    {
        $migrations = new ExecutedMigrations();

        static::assertCount(0, $migrations);
        static::assertTrue($migrations->isEmpty());
        static::assertNull($migrations->latest());
    }

    public function test_get_of_a_version_that_does_not_exist(): void
    {
        $this->expectExceptionObject(new MigrationException('Migration version "1" not found.'));

        new ExecutedMigrations()->get(Version::fromString('1'));
    }

    /**
     * @param list<ExecutedMigration> $rows
     */
    #[DataProvider('rows_of_one_version')]
    public function test_last_row_of_a_version_wins(array $rows, ?ExecutedMigration $expected): void
    {
        $migrations = new ExecutedMigrations(...$rows);

        static::assertSame($expected === null ? [] : [$expected], iterator_to_array($migrations));
        static::assertSame($expected, $migrations->latest());
        static::assertSame($expected !== null, $migrations->has(Version::fromString('20270104120000')));
    }

    public function test_versions_of_digits_are_sorted_as_numbers(): void
    {
        $at = new DateTimeImmutable('2027-01-04 12:00:00 UTC');
        $first = ExecutedMigration::executed(Version::fromString('99999'), $at, 1, 1);
        $second = ExecutedMigration::executed(Version::fromString('100000'), $at, 1, 1);

        static::assertSame([$first, $second], iterator_to_array(new ExecutedMigrations($second, $first)));
    }

    public function test_migrations_are_sorted_by_version(): void
    {
        $at = new DateTimeImmutable('2027-01-04 12:00:00 UTC');
        $first = ExecutedMigration::executed(Version::fromString('1'), $at, 1, 1);
        $second = ExecutedMigration::failed(Direction::UP, Version::fromString('2'), $at, 1, 1, 'error');
        $third = ExecutedMigration::executed(Version::fromString('3'), $at, 1, 1);
        $migrations = new ExecutedMigrations($third, $first, $second);

        static::assertCount(3, $migrations);
        static::assertFalse($migrations->isEmpty());
        static::assertSame([$first, $second, $third], iterator_to_array($migrations));
        static::assertSame($third, $migrations->latest());
        static::assertSame($second, $migrations->get(Version::fromString('2')));
        static::assertFalse($migrations->has(Version::fromString('4')));
    }
}
