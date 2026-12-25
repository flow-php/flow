<?php

declare(strict_types=1);

namespace Flow\ClickHouse\Migrations\Store;

use Flow\ClickHouse\Exception\MigrationException;

interface MigrationStore
{
    public function executedMigrations(): ExecutedMigrations;

    public function initialize(): void;

    public function isInitialized(): bool;

    /**
     * @throws MigrationException
     */
    public function record(ExecutedMigration $migration): void;

    public function reset(): void;
}
