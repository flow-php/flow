<?php

declare(strict_types=1);

namespace Flow\ClickHouse\Migrations\Repository;

use Flow\ClickHouse\Exception\MigrationException;
use Flow\ClickHouse\Migrations\Configuration;
use Flow\ClickHouse\Migrations\Migration;
use Flow\ClickHouse\Migrations\Rollback;
use Flow\ClickHouse\Migrations\Version;
use Flow\Filesystem\Filesystem;
use Flow\Filesystem\Path;
use Flow\Filesystem\Path\Filter\KeepAll;

use function preg_match;

final readonly class FilesystemMigrationRepository implements MigrationRepository
{
    /**
     * @throws MigrationException
     */
    public function __construct(
        private Filesystem $filesystem,
        private Path $migrationsDirectory,
        private Configuration $configuration,
    ) {
        if (!$migrationsDirectory->isLocal()) {
            throw MigrationException::directoryNotLocal($migrationsDirectory->uri());
        }
    }

    /**
     * @throws MigrationException
     */
    public function all(): AvailableMigrations
    {
        $migrations = [];

        foreach ($this->filesystem->list(
            Path::from($this->migrationsDirectory->path() . '/*'),
            new KeepAll(),
        ) as $entry) {
            $matches = [];

            if ($entry->isFile() || preg_match('/^(\w+?)(?:_(.+))?$/D', $entry->path->basename(), $matches) !== 1) {
                continue;
            }

            $migrations[] = $this->load(
                $entry->path,
                Version::fromString($matches[1] ?? ''),
                $matches[2] ?? $matches[1] ?? '',
            );
        }

        return new AvailableMigrations(...$migrations);
    }

    /**
     * @throws MigrationException
     */
    public function get(Version $version): AvailableMigration
    {
        return $this->all()->get($version);
    }

    /**
     * @throws MigrationException
     */
    public function has(Version $version): bool
    {
        return $this->all()->has($version);
    }

    /**
     * @throws MigrationException
     */
    private function load(Path $directory, Version $version, string $name): AvailableMigration
    {
        $migrationPath = Path::from($directory->path() . '/' . $this->configuration->migrationFileName);

        if ($this->filesystem->status($migrationPath) === null) {
            throw MigrationException::missingMigrationFile($directory->path(), $this->configuration->migrationFileName);
        }

        // @mago-expect analysis:mixed-assignment
        $migration = require $migrationPath->path();

        if (!$migration instanceof Migration) {
            throw MigrationException::invalidMigration($migrationPath->path());
        }

        $rollback = null;
        $rollbackPath = Path::from($directory->path() . '/' . $this->configuration->rollbackFileName);

        if ($this->filesystem->status($rollbackPath) !== null) {
            // @mago-expect analysis:mixed-assignment
            $rollback = require $rollbackPath->path();

            if (!$rollback instanceof Rollback) {
                throw MigrationException::invalidRollback($rollbackPath->path());
            }
        }

        return new AvailableMigration($version, $name, $migration, $rollback);
    }
}
