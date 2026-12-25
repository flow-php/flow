<?php

declare(strict_types=1);

namespace Flow\ClickHouse\Exception;

use Flow\ClickHouse\Migrations\MigrationState;
use Flow\ClickHouse\Migrations\Store\ExecutedMigration;
use Flow\ClickHouse\Migrations\Version;
use RuntimeException;

use function array_map;
use function implode;
use function sprintf;

class MigrationException extends RuntimeException
{
    public static function alreadyExecuted(Version $version): self
    {
        return new self(sprintf(
            'Migration "%s" is already executed. Roll it back first to execute it again.',
            $version,
        ));
    }

    public static function attributeNotFound(string $name): self
    {
        return new self(sprintf('Migration context attribute "%s" not found.', $name));
    }

    public static function cannotResolveTo(MigrationState $state): self
    {
        return new self(sprintf('A migration can be resolved to PENDING or EXECUTED, not to %s.', $state->name));
    }

    public static function directoryExists(string $directory): self
    {
        return new self(sprintf(
            'Migration directory "%s" exists already, and Flow never overwrites a migration. Generate it again for a new version, or remove the directory.',
            $directory,
        ));
    }

    public static function directoryNotLocal(string $uri): self
    {
        return new self(sprintf('Migrations are PHP files and must be on a local disk, "%s" is not.', $uri));
    }

    public static function invalidMigration(string $path): self
    {
        return new self(sprintf('Migration file "%s" must return an instance of Migration.', $path));
    }

    public static function invalidMigrationName(string $name): self
    {
        return new self(sprintf('Migration name "%s" can have only letters, digits and "_".', $name));
    }

    public static function invalidRollback(string $path): self
    {
        return new self(sprintf('Rollback file "%s" must return an instance of Rollback.', $path));
    }

    public static function invalidVersionFormat(string $version): self
    {
        return new self(sprintf(
            'Invalid migration version format: "%s". Expected non-empty alphanumeric string (max 255 chars).',
            $version,
        ));
    }

    public static function irreversibleMigration(Version $version): self
    {
        return new self(sprintf('Migration "%s" is irreversible and cannot be rolled back.', $version));
    }

    public static function lockNotHeld(string $name, string $table): self
    {
        return new self(sprintf(
            'The migration lock "%s" was not held at release: somebody removed its table %s during the run. Make sure that no other process ran migrations at the same time.',
            $name,
            $table,
        ));
    }

    public static function lockOnSeparateServers(int $hosts, string $database, string $engine): self
    {
        return new self(sprintf(
            'This server belongs to a cluster of %d hosts, and database "%s" has engine %s. A lock table there does not stop a run on another server. Use a database with engine Replicated, or pass an own MigrationLock, or NoMigrationLock if only one process runs migrations.',
            $hosts,
            $database,
            $engine,
        ));
    }

    public static function lockStillHeld(string $name, string $table, QueryException $previous): self
    {
        return new self(
            sprintf(
                'The migration lock "%s" is still held, because ClickHouse did not remove its table %s. Remove it before the next run: DROP TABLE %s. The error: %s',
                $name,
                $table,
                $table,
                $previous->getMessage(),
            ),
            0,
            $previous,
        );
    }

    public static function missingMigrationFile(string $directory, string $fileName): self
    {
        return new self(sprintf('Migration directory "%s" must contain %s.', $directory, $fileName));
    }

    public static function noChangesDetected(): self
    {
        return new self('No changes detected between source and target catalog.');
    }

    public static function notExecuted(Version $version): self
    {
        return new self(sprintf('Migration "%s" is not executed, there is nothing to roll back.', $version));
    }

    public static function nothingToResolve(Version $version, bool $executed): self
    {
        return new self(sprintf(
            'Migration "%s" is %s. Only a failed migration, or one without an end, can be resolved.',
            $version,
            $executed ? 'executed' : 'not executed',
        ));
    }

    public static function outOfOrder(Version $latestExecuted, Version ...$pending): self
    {
        return new self(sprintf(
            'Pending migrations "%s" are older than the latest executed migration "%s". Switch the migration mode to "all_pending" (MigrationMode::ALL_PENDING) to run them, or execute each version explicitly.',
            implode('", "', array_map(static fn(Version $version): string => (string) $version, $pending)),
            $latestExecuted,
        ));
    }

    public static function rowNotReadBack(ExecutedMigration $row): self
    {
        return new self(sprintf(
            $row->state === 'executed' || $row->state === 'reverted'
                ? 'Migration "%s" is done, but its row cannot be read back. The read probably reached another replica. Set select_sequential_consistency in the connection settings.'
                : 'The row of migration "%s" cannot be read back. The read probably reached another replica. Set select_sequential_consistency in the connection settings.',
            $row->version,
        ));
    }

    public static function unknownState(string $version, string $state): self
    {
        return new self(sprintf(
            'Migration "%s" has the state "%s", which Flow does not know. Known states: started, executed, failed, reverted.',
            $version,
            $state,
        ));
    }

    public static function versionNotFound(string $version): self
    {
        return new self(sprintf('Migration version "%s" not found.', $version));
    }

    public static function versionWithUnderscore(Version $version): self
    {
        return new self(sprintf(
            'Migration version "%s" has "_". The directory name separates the version from the name at the first "_". Use a version format without "_", for example "YmdHis".',
            $version,
        ));
    }
}
