<?php

declare(strict_types=1);

namespace Flow\ClickHouse\Tests\Double;

use Flow\ClickHouse\Migrations\Repository\AvailableMigration;
use Flow\ClickHouse\Migrations\Repository\AvailableMigrations;
use Flow\ClickHouse\Migrations\Repository\MigrationRepository;
use Flow\ClickHouse\Migrations\Version;

final readonly class FakeMigrationRepository implements MigrationRepository
{
    private AvailableMigrations $migrations;

    public function __construct(AvailableMigration ...$migrations)
    {
        $this->migrations = new AvailableMigrations(...$migrations);
    }

    public function all(): AvailableMigrations
    {
        return $this->migrations;
    }

    public function get(Version $version): AvailableMigration
    {
        return $this->migrations->get($version);
    }

    public function has(Version $version): bool
    {
        return $this->migrations->has($version);
    }
}
