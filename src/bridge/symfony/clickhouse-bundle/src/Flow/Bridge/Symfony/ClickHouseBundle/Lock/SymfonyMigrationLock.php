<?php

declare(strict_types=1);

namespace Flow\Bridge\Symfony\ClickHouseBundle\Lock;

use Flow\ClickHouse\Exception\MigrationException;
use Flow\ClickHouse\Migrations\Lock\MigrationLock;
use Symfony\Component\Lock\LockFactory;
use Symfony\Component\Lock\LockInterface;

use function sprintf;

final class SymfonyMigrationLock implements MigrationLock
{
    /**
     * @var array<string, LockInterface>
     */
    private array $locks = [];

    public function __construct(
        private readonly LockFactory $factory,
        private readonly float $ttlSeconds = 3600.0,
    ) {}

    public function acquire(string $name): bool
    {
        $lock = $this->factory->createLock($name, $this->ttlSeconds);

        if (!$lock->acquire()) {
            return false;
        }

        $this->locks[$name] = $lock;

        return true;
    }

    public function holder(string $name): ?string
    {
        return null;
    }

    public function release(string $name): void
    {
        $lock = $this->locks[$name] ?? null;
        unset($this->locks[$name]);

        if ($lock === null || !$lock->isAcquired()) {
            throw new MigrationException(sprintf(
                'The migration lock "%s" expired before the migrations finished. Raise flow_clickhouse.migrations.lock.ttl above the duration of the longest migration run.',
                $name,
            ));
        }

        $lock->release();
    }
}
