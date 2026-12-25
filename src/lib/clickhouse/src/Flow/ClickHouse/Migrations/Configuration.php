<?php

declare(strict_types=1);

namespace Flow\ClickHouse\Migrations;

use Flow\ClickHouse\Client\Client;
use Flow\ClickHouse\Migrations\Lock\MigrationLock;
use Flow\ClickHouse\Migrations\Lock\TableMigrationLock;
use Flow\ClickHouse\Schema\CatalogProvider;
use Flow\ClickHouse\Schema\Exclusion\ExclusionPolicy;
use InvalidArgumentException;

use function preg_match;
use function sprintf;

final readonly class Configuration
{
    public MigrationLock $lock;

    /**
     * @param null|string $tableDatabase null: the database of the client
     * @param array<string, mixed> $attributes own data for migrations
     * @param null|MigrationLock $lock null: TableMigrationLock
     *
     * @throws InvalidArgumentException
     */
    public function __construct(
        public Client $client,
        public CatalogProvider $targetCatalogProvider,
        public string $migrationsDirectory,
        public string $migrationsNamespace,
        public string $tableName = 'flow_migrations',
        public ?string $tableDatabase = null,
        public string $migrationFileName = 'migration.php',
        public string $rollbackFileName = 'rollback.php',
        public bool $generateRollback = true,
        public ?ExclusionPolicy $exclusionPolicy = null,
        public bool $dropIfExists = false,
        public array $attributes = [],
        public MigrationMode $mode = MigrationMode::ALL_PENDING,
        ?MigrationLock $lock = null,
    ) {
        foreach ([$migrationFileName, $rollbackFileName] as $fileName) {
            if (preg_match('/^(?!\.{1,2}$)[^\/\\\\]+$/D', $fileName) !== 1) {
                throw new InvalidArgumentException(sprintf(
                    '"%s" is not a file name for a migration. Pass a name without a directory, for example migration.php.',
                    $fileName,
                ));
            }
        }

        if (
            preg_match(
                '/^[a-z_\x80-\xff][\w\x80-\xff]*(?:\\\\[a-z_\x80-\xff][\w\x80-\xff]*)*$/iD',
                $migrationsNamespace,
            ) !== 1
        ) {
            throw new InvalidArgumentException(sprintf(
                '"%s" is not a PHP namespace for migrations. Pass one like App\Migrations, without a backslash at the start or the end.',
                $migrationsNamespace,
            ));
        }

        $this->lock = $lock ?? new TableMigrationLock($client);
    }

    public function versionTableDatabase(): string
    {
        return $this->tableDatabase ?? $this->client->parameters()->database();
    }
}
