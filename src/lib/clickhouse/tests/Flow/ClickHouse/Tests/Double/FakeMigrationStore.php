<?php

declare(strict_types=1);

namespace Flow\ClickHouse\Tests\Double;

use ArrayObject;
use Flow\ClickHouse\Migrations\Store\ExecutedMigration;
use Flow\ClickHouse\Migrations\Store\ExecutedMigrations;
use Flow\ClickHouse\Migrations\Store\MigrationStore;
use Throwable;

final class FakeMigrationStore implements MigrationStore
{
    /** @var array<string, Throwable> */
    public array $failures = [];

    /** @var list<ExecutedMigration> */
    public array $records = [];

    private bool $initialized = false;

    /**
     * @param ArrayObject<int, string> $calls
     */
    public function __construct(
        private readonly ArrayObject $calls = new ArrayObject(),
    ) {}

    public function executedMigrations(): ExecutedMigrations
    {
        return new ExecutedMigrations(...$this->records);
    }

    public function initialize(): void
    {
        $this->calls->append('initialize');
        $this->initialized = true;
    }

    public function isInitialized(): bool
    {
        return $this->initialized;
    }

    public function record(ExecutedMigration $migration): void
    {
        $this->calls->append($migration->state . ' ' . (string) $migration->version);

        if (($this->failures[$migration->state] ?? null) !== null) {
            throw $this->failures[$migration->state];
        }

        $this->records[] = $migration;
    }

    public function reset(): void
    {
        $this->records = [];
    }
}
