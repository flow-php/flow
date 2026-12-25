<?php

declare(strict_types=1);

namespace Flow\ClickHouse\Migrations\Store;

use ArrayIterator;
use Countable;
use Flow\ClickHouse\Exception\MigrationException;
use Flow\ClickHouse\Migrations\Version;
use IteratorAggregate;

use function array_filter;
use function array_last;
use function count;
use function usort;

/**
 * @implements IteratorAggregate<int, ExecutedMigration>
 */
final readonly class ExecutedMigrations implements Countable, IteratorAggregate
{
    /** @var list<ExecutedMigration> */
    private array $migrations;

    /**
     * @param ExecutedMigration ...$rows in the order in which they were recorded, the last one of a version wins
     */
    public function __construct(ExecutedMigration ...$rows)
    {
        $last = [];

        foreach ($rows as $row) {
            $last[(string) $row->version] = $row;
        }

        $migrations = array_filter($last, static fn(ExecutedMigration $row): bool => $row->state !== 'reverted');
        usort($migrations, static fn(
            ExecutedMigration $a,
            ExecutedMigration $b,
        ): int => $a->version->compare($b->version));

        $this->migrations = $migrations;
    }

    public function count(): int
    {
        return count($this->migrations);
    }

    /**
     * @throws MigrationException
     */
    public function get(Version $version): ExecutedMigration
    {
        return $this->find($version) ?? throw MigrationException::versionNotFound((string) $version);
    }

    /**
     * @return ArrayIterator<int, ExecutedMigration>
     */
    public function getIterator(): ArrayIterator
    {
        return new ArrayIterator($this->migrations);
    }

    public function has(Version $version): bool
    {
        return $this->find($version) !== null;
    }

    public function isEmpty(): bool
    {
        return $this->migrations === [];
    }

    public function latest(): ?ExecutedMigration
    {
        return array_last($this->migrations);
    }

    private function find(Version $version): ?ExecutedMigration
    {
        foreach ($this->migrations as $migration) {
            if ($migration->version->equals($version)) {
                return $migration;
            }
        }

        return null;
    }
}
