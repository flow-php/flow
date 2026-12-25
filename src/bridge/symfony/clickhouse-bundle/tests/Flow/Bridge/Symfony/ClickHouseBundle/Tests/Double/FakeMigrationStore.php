<?php

declare(strict_types=1);

namespace Flow\Bridge\Symfony\ClickHouseBundle\Tests\Double;

use Flow\ClickHouse\Migrations\Store\ExecutedMigration;
use Flow\ClickHouse\Migrations\Store\ExecutedMigrations;
use Flow\ClickHouse\Migrations\Store\MigrationStore;
use Throwable;

final class FakeMigrationStore implements MigrationStore
{
    /** @var list<ExecutedMigration> */
    public array $records = [];

    public ?Throwable $readFailure = null;

    private bool $initialized = false;

    private int $reads = 0;

    public function executedMigrations(): ExecutedMigrations
    {
        $this->reads++;

        if ($this->readFailure !== null) {
            throw $this->readFailure;
        }

        return new ExecutedMigrations(...$this->records);
    }

    public function initialize(): void
    {
        $this->initialized = true;
    }

    public function isInitialized(): bool
    {
        return $this->initialized;
    }

    public function reads(): int
    {
        return $this->reads;
    }

    public function record(ExecutedMigration $migration): void
    {
        $this->records[] = $migration;
    }

    public function reset(): void
    {
        $this->records = [];
    }
}
