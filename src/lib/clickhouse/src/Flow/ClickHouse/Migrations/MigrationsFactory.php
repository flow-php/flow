<?php

declare(strict_types=1);

namespace Flow\ClickHouse\Migrations;

use Flow\ClickHouse\Exception\MigrationException;
use Flow\ClickHouse\Migrations\Generator\DiffMigrationGenerator;
use Flow\ClickHouse\Migrations\Generator\FilesystemMigrationGenerator;
use Flow\ClickHouse\Migrations\Generator\MigrationGenerator;
use Flow\ClickHouse\Migrations\Lock\TableMigrationLock;
use Flow\ClickHouse\Migrations\Repository\FilesystemMigrationRepository;
use Flow\ClickHouse\Migrations\Repository\MigrationRepository;
use Flow\ClickHouse\Migrations\Store\ClickHouseMigrationStore;
use Flow\ClickHouse\Migrations\Store\MigrationStore;
use Flow\ClickHouse\Migrations\VersionGenerator\TimestampVersionGenerator;
use Flow\ClickHouse\Schema\Exclusion\SchemaObjectType;
use Flow\Filesystem\Local\NativeLocalFilesystem;
use Flow\Filesystem\Path;

use function Flow\ClickHouse\DSL\clickhouse_catalog_comparator;
use function Flow\ClickHouse\DSL\clickhouse_client_catalog_provider;
use function Flow\ClickHouse\DSL\clickhouse_exclude_any;
use function Flow\ClickHouse\DSL\clickhouse_exclude_exact;
use function Flow\ClickHouse\DSL\clickhouse_exclude_scoped;

final readonly class MigrationsFactory
{
    private MigrationRepository $repository;

    /**
     * @param null|MigrationRepository $repository null: the files in the directory of the configuration
     *
     * @throws MigrationException
     */
    public function __construct(
        private Configuration $configuration,
        ?MigrationRepository $repository = null,
    ) {
        $this->repository = $repository ?? new FilesystemMigrationRepository(
            new NativeLocalFilesystem(),
            Path::from($configuration->migrationsDirectory),
            $configuration,
        );
    }

    /**
     * @param null|MigrationGenerator $generator null: files in the directory of the configuration
     */
    public function createDiffGenerator(?MigrationGenerator $generator = null): DiffMigrationGenerator
    {
        $client = $this->configuration->client;
        $tableName = $this->configuration->tableName;
        $migrationTables = clickhouse_exclude_scoped(
            clickhouse_exclude_any(
                clickhouse_exclude_exact($tableName),
                clickhouse_exclude_exact(TableMigrationLock::tableNameFor($tableName)),
            ),
            SchemaObjectType::TABLE,
            $this->configuration->versionTableDatabase(),
        );

        return new DiffMigrationGenerator(
            clickhouse_client_catalog_provider(
                $client,
                $this->configuration->targetCatalogProvider->get()->names(),
                $this->configuration->exclusionPolicy === null
                    ? $migrationTables
                    : clickhouse_exclude_any($migrationTables, $this->configuration->exclusionPolicy),
            ),
            $this->configuration->targetCatalogProvider,
            clickhouse_catalog_comparator($client),
            $generator ?? new FilesystemMigrationGenerator(
                $this->configuration,
                new TimestampVersionGenerator(),
                new NativeLocalFilesystem(),
            ),
            $this->configuration->generateRollback,
            $this->configuration->dropIfExists,
        );
    }

    public function createMigrator(): Migrator
    {
        return new Migrator($this->repository, $this->createStore(), $this->configuration);
    }

    public function createStore(): MigrationStore
    {
        return new ClickHouseMigrationStore($this->configuration);
    }

    public function createVersionResolver(): VersionResolver
    {
        return new VersionResolver($this->repository, $this->createStore());
    }
}
