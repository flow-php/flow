<?php

declare(strict_types=1);

namespace Flow\Bridge\Symfony\ClickHouseBundle\Tests\Context;

use Flow\Filesystem\Local\NativeLocalFilesystem;
use Flow\Filesystem\Path;
use LogicException;

use function bin2hex;
use function dirname;
use function Flow\Filesystem\DSL\native_local_filesystem;
use function Flow\Filesystem\DSL\path;
use function Flow\Types\DSL\type_string;
use function getcwd;
use function ltrim;
use function random_bytes;
use function sort;
use function sprintf;
use function str_starts_with;
use function strlen;
use function substr;
use function var_export;

final readonly class FilesystemContext
{
    private NativeLocalFilesystem $filesystem;

    private Path $directory;

    public function __construct()
    {
        $this->filesystem = native_local_filesystem();
        $this->directory = path(dirname(__DIR__, 7) . '/var/tests/flow_sql_' . bin2hex(random_bytes(4)));
        $this->writeFile('.keep', '');
    }

    public function cleanup(): void
    {
        $this->filesystem->rm($this->directory);
    }

    public function path(string $relative = ''): Path
    {
        return $relative === '' ? $this->directory : path($this->directory->path() . '/' . ltrim($relative, '/'));
    }

    /**
     * @return list<string> the files of all subdirectories, relative to the directory, sorted
     */
    public function files(): array
    {
        $files = [];

        foreach ($this->filesystem->list($this->directory->suffix('/**/*')) as $status) {
            if ($status->isFile() && $status->path->basename() !== '.keep') {
                $files[] = substr($status->path->path(), strlen($this->directory->path()) + 1);
            }
        }

        sort($files);

        return $files;
    }

    /**
     * @param list<string> $statements of the migration
     * @param null|list<string> $rollback null: no rollback file
     */
    public function writeMigration(string $directory, array $statements = [], ?array $rollback = null): void
    {
        $this->writeFile($directory . '/migration.php', sprintf(<<<'PHP'
            <?php

            declare(strict_types=1);

            use Flow\ClickHouse\Migrations\Migration;
            use Flow\ClickHouse\Migrations\MigrationContext;

            return new class implements Migration {
                public function migrate(MigrationContext $context): void
                {
                    foreach (%s as $statement) {
                        $context->client->execute($statement);
                    }
                }
            };

            PHP, var_export($statements, true)));

        if ($rollback === null) {
            return;
        }

        $this->writeFile($directory . '/rollback.php', sprintf(<<<'PHP'
            <?php

            declare(strict_types=1);

            use Flow\ClickHouse\Migrations\MigrationContext;
            use Flow\ClickHouse\Migrations\Rollback;

            return new class implements Rollback {
                public function rollback(MigrationContext $context): void
                {
                    foreach (%s as $statement) {
                        $context->client->execute($statement);
                    }
                }
            };

            PHP, var_export($rollback, true)));
    }

    public function writeTableMigration(string $version, string $table): void
    {
        $this->writeMigration(
            "{$version}_{$table}",
            ["CREATE TABLE {$table} (id UInt64) ENGINE = MergeTree ORDER BY id"],
            ["DROP TABLE {$table}"],
        );
    }

    public function currentDirectory(): string
    {
        return type_string()->assert(getcwd());
    }

    public function relativePath(): string
    {
        $current = $this->currentDirectory() . '/';

        if (!str_starts_with($this->directory->path(), $current)) {
            throw new LogicException("The test directory is not inside the current directory {$current}");
        }

        return substr($this->directory->path(), strlen($current));
    }

    public function readFile(string $relative): string
    {
        return $this->filesystem->readFrom($this->path($relative))->content();
    }

    public function writeFile(string $relative, string $content): Path
    {
        $path = $this->path($relative);
        $this->filesystem->writeTo($path)->append($content)->close();

        return $path;
    }
}
