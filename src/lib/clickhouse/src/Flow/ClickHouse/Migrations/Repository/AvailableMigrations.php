<?php

declare(strict_types=1);

namespace Flow\ClickHouse\Migrations\Repository;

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
 * @implements IteratorAggregate<int, AvailableMigration>
 */
final readonly class AvailableMigrations implements Countable, IteratorAggregate
{
    /** @var list<AvailableMigration> */
    private array $migrations;

    public function __construct(AvailableMigration ...$migrations)
    {
        usort($migrations, static fn(
            AvailableMigration $a,
            AvailableMigration $b,
        ): int => $a->version->compare($b->version));

        $this->migrations = $migrations;
    }

    public function after(Version $version): self
    {
        return new self(...array_filter(
            $this->migrations,
            static fn(AvailableMigration $migration): bool => $migration->version->isAfter($version),
        ));
    }

    public function count(): int
    {
        return count($this->migrations);
    }

    public function first(): ?AvailableMigration
    {
        return $this->migrations[0] ?? null;
    }

    /**
     * @throws MigrationException
     */
    public function get(Version $version): AvailableMigration
    {
        return $this->find($version) ?? throw MigrationException::versionNotFound((string) $version);
    }

    /**
     * @return ArrayIterator<int, AvailableMigration>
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

    public function last(): ?AvailableMigration
    {
        return array_last($this->migrations);
    }

    public function upTo(Version $version): self
    {
        return new self(...array_filter(
            $this->migrations,
            static fn(AvailableMigration $migration): bool => !$migration->version->isAfter($version),
        ));
    }

    private function find(Version $version): ?AvailableMigration
    {
        foreach ($this->migrations as $migration) {
            if ($migration->version->equals($version)) {
                return $migration;
            }
        }

        return null;
    }
}
