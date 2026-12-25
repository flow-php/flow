<?php

declare(strict_types=1);

namespace Flow\ClickHouse\Tests\Unit\Migrations;

use DateTimeImmutable;
use Flow\ClickHouse\Migrations\MigrationState;
use Flow\ClickHouse\Migrations\MigrationStatus;
use Flow\ClickHouse\Migrations\MigrationStatusList;
use Flow\ClickHouse\Migrations\Version;
use PHPUnit\Framework\TestCase;

use function iterator_to_array;

final class MigrationStatusListTest extends TestCase
{
    public function test_empty_list(): void
    {
        $list = new MigrationStatusList();

        static::assertCount(0, $list);
        static::assertTrue($list->isEmpty());
        static::assertSame([], iterator_to_array($list));
    }

    public function test_filters(): void
    {
        $at = new DateTimeImmutable('2027-01-04 12:00:00 UTC');
        $executed = new MigrationStatus(Version::fromString('1'), 'first', MigrationState::EXECUTED, $at, 42);
        $failed = new MigrationStatus(Version::fromString('2'), 'second', MigrationState::FAILED, $at, 7, 'code 60');
        $pending = new MigrationStatus(Version::fromString('3'), 'third', MigrationState::PENDING, null);
        $unavailable = new MigrationStatus(Version::fromString('4'), 'fourth', MigrationState::UNAVAILABLE, $at);
        $list = new MigrationStatusList($executed, $failed, $pending, $unavailable);

        static::assertCount(4, $list);
        static::assertFalse($list->isEmpty());
        static::assertSame([$executed, $failed, $pending, $unavailable], iterator_to_array($list));
        static::assertSame([$executed], iterator_to_array($list->executed()));
        static::assertSame([$pending], iterator_to_array($list->pending()));
        static::assertSame([$failed], iterator_to_array($list->failed()));
        static::assertSame([$unavailable], iterator_to_array($list->unavailable()));
    }

    public function test_status(): void
    {
        $failed = new MigrationStatus(Version::fromString('1'), 'first', MigrationState::FAILED, null, 42, 'code 60');
        $pending = new MigrationStatus(Version::fromString('2'), 'second', MigrationState::PENDING, null);

        static::assertSame(42, $failed->executionTimeMs);
        static::assertSame('code 60', $failed->error);
        static::assertNull($pending->executionTimeMs);
        static::assertNull($pending->error);
    }
}
