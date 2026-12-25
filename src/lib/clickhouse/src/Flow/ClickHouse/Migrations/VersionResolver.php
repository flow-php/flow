<?php

declare(strict_types=1);

namespace Flow\ClickHouse\Migrations;

use Flow\ClickHouse\Exception\MigrationException;
use Flow\ClickHouse\Migrations\Repository\MigrationRepository;
use Flow\ClickHouse\Migrations\Store\MigrationStore;

use function count;
use function is_string;
use function iterator_to_array;

final readonly class VersionResolver
{
    public function __construct(
        private MigrationRepository $repository,
        private MigrationStore $store,
    ) {}

    /**
     * @throws MigrationException
     */
    public function resolve(VersionAlias|string $alias): Version
    {
        if (is_string($alias)) {
            $version = $alias;
            $alias = VersionAlias::tryFrom($version);

            if ($alias === null) {
                return Version::fromString($version);
            }
        }

        return (
            match ($alias) {
                VersionAlias::FIRST => $this->repository->all()->first()?->version,
                VersionAlias::LATEST => $this->repository->all()->last()?->version,
                VersionAlias::NEXT => $this->next(),
                VersionAlias::PREV => $this->previous(),
            } ?? throw MigrationException::versionNotFound($alias->value)
        );
    }

    private function next(): ?Version
    {
        $latest = $this->store->executedMigrations()->latest();
        $available = $this->repository->all();

        return ($latest === null ? $available : $available->after($latest->version))->first()?->version;
    }

    private function previous(): ?Version
    {
        $latest = $this->store->executedMigrations()->latest();

        if ($latest === null) {
            return null;
        }

        $migrations = iterator_to_array($this->repository->all()->upTo($latest->version));

        return $migrations[count($migrations) - 2]->version ?? Version::fromString('0');
    }
}
