<?php

declare(strict_types=1);

namespace Flow\ClickHouse\Tests\Unit\Migrations\Store;

use DateTimeImmutable;
use Flow\ClickHouse\Migrations\Direction;
use Flow\ClickHouse\Migrations\Store\ExecutedMigration;
use Flow\ClickHouse\Migrations\Version;
use PHPUnit\Framework\TestCase;

use function get_object_vars;

final class ExecutedMigrationTest extends TestCase
{
    public function test_states(): void
    {
        $version = Version::fromString('1');
        $at = new DateTimeImmutable('2027-01-04 12:00:00 UTC');

        static::assertSame(
            [
                'version' => $version,
                'state' => 'started',
                'direction' => Direction::DOWN,
                'executedAt' => $at,
                'executionTimeMs' => null,
                'statements' => 0,
                'error' => null,
            ],
            get_object_vars(ExecutedMigration::started(Direction::DOWN, $version, $at)),
        );
        static::assertSame(
            [
                'version' => $version,
                'state' => 'executed',
                'direction' => Direction::UP,
                'executedAt' => $at,
                'executionTimeMs' => 10,
                'statements' => 2,
                'error' => null,
            ],
            get_object_vars(ExecutedMigration::executed($version, $at, 10, 2)),
        );
        static::assertSame(
            [
                'version' => $version,
                'state' => 'failed',
                'direction' => Direction::DOWN,
                'executedAt' => $at,
                'executionTimeMs' => 11,
                'statements' => 1,
                'error' => 'code 60',
            ],
            get_object_vars(ExecutedMigration::failed(Direction::DOWN, $version, $at, 11, 1, 'code 60')),
        );
        static::assertSame(
            [
                'version' => $version,
                'state' => 'reverted',
                'direction' => Direction::DOWN,
                'executedAt' => $at,
                'executionTimeMs' => 12,
                'statements' => 3,
                'error' => null,
            ],
            get_object_vars(ExecutedMigration::reverted($version, $at, 12, 3)),
        );
    }
}
