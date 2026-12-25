<?php

declare(strict_types=1);

namespace Flow\ClickHouse\Migrations\Repository;

use Flow\ClickHouse\Exception\MigrationException;
use Flow\ClickHouse\Migrations\Version;

interface MigrationRepository
{
    /**
     * @throws MigrationException
     */
    public function all(): AvailableMigrations;

    /**
     * @throws MigrationException
     */
    public function get(Version $version): AvailableMigration;

    /**
     * @throws MigrationException
     */
    public function has(Version $version): bool;
}
