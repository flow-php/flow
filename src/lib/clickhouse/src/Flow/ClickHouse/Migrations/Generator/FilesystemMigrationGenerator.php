<?php

declare(strict_types=1);

namespace Flow\ClickHouse\Migrations\Generator;

use Flow\ClickHouse\Exception\MigrationException;
use Flow\ClickHouse\Migrations\Configuration;
use Flow\ClickHouse\Migrations\Version;
use Flow\ClickHouse\Migrations\VersionGenerator;
use Flow\Filesystem\Filesystem;
use Flow\Filesystem\Path;
use Flow\Filesystem\Path\Filter\KeepAll;

use function array_map;
use function implode;
use function preg_match;
use function preg_replace;
use function sprintf;
use function str_contains;
use function str_starts_with;

final readonly class FilesystemMigrationGenerator implements MigrationGenerator
{
    private const string MIGRATION = <<<'PHP'
        <?php

        declare(strict_types=1);

        namespace %s;

        use Flow\ClickHouse\Migrations\Migration;
        use Flow\ClickHouse\Migrations\MigrationContext;

        return new class implements Migration {
            public function migrate(MigrationContext $context): void
            {
        %s    }
        };

        PHP;

    private const string ROLLBACK = <<<'PHP'
        <?php

        declare(strict_types=1);

        namespace %s;

        use Flow\ClickHouse\Migrations\MigrationContext;
        use Flow\ClickHouse\Migrations\Rollback;

        return new class implements Rollback {
            public function rollback(MigrationContext $context): void
            {
        %s    }
        };

        PHP;

    private const string TODO = "        // TODO: implement\n";

    private const string INDENT = '            ';

    public function __construct(
        private Configuration $configuration,
        private VersionGenerator $versionGenerator,
        private Filesystem $filesystem,
    ) {}

    /**
     * @throws MigrationException
     */
    public function generateDataMigration(?string $name = null): GeneratedMigration
    {
        return $this->write($name, self::TODO, $this->configuration->generateRollback ? self::TODO : null);
    }

    /**
     * @param list<string> $upSql
     * @param null|list<string> $downSql null: no rollback
     *
     * @throws MigrationException
     */
    public function generateSchemaMigration(?string $name, array $upSql, ?array $downSql = null): GeneratedMigration
    {
        return $this->write($name, self::calls($upSql), $downSql === null ? null : self::calls($downSql));
    }

    /**
     * @param list<string> $statements
     */
    private static function calls(array $statements): string
    {
        return implode('', array_map(self::call(...), $statements));
    }

    private static function call(string $statement): string
    {
        $marker = 'SQL';

        // PHP ends a nowdoc at the first line that starts with its marker, also in the middle of the text
        for ($number = 1; preg_match('/(?:^|[\r\n])[ \t]*' . $marker . '/', $statement) === 1; $number++) {
            $marker = 'SQL_' . $number;
        }

        return sprintf(
            "        \$context->client->execute(<<<'%s'\n%s%s\n%s%s);\n",
            $marker,
            self::INDENT,
            (string) preg_replace('/\r\n|\n|\r/', '$0' . self::INDENT, $statement),
            self::INDENT,
            $marker,
        );
    }

    /**
     * @throws MigrationException
     */
    private function write(?string $name, string $migration, ?string $rollback): GeneratedMigration
    {
        if ($name !== null && preg_match('/^[a-zA-Z0-9_]+$/D', $name) !== 1) {
            throw MigrationException::invalidMigrationName($name);
        }

        $version = $this->versionGenerator->generate();

        if (str_contains((string) $version, '_')) {
            throw MigrationException::versionWithUnderscore($version);
        }

        $this->refuseExisting($version);
        $directory =
            $this->configuration->migrationsDirectory
            . '/'
            . (string) $version
            . ($name === null ? '' : '_' . $name)
            . '/';

        $this->writeFile($directory . $this->configuration->migrationFileName, self::MIGRATION, $migration);

        if ($rollback === null) {
            return new GeneratedMigration(
                $version,
                Path::from($directory . $this->configuration->migrationFileName),
                null,
            );
        }

        $this->writeFile($directory . $this->configuration->rollbackFileName, self::ROLLBACK, $rollback);

        return new GeneratedMigration(
            $version,
            Path::from($directory . $this->configuration->migrationFileName),
            Path::from($directory . $this->configuration->rollbackFileName),
        );
    }

    /**
     * @throws MigrationException
     */
    private function refuseExisting(Version $version): void
    {
        foreach ($this->filesystem->list(
            Path::from($this->configuration->migrationsDirectory . '/*'),
            new KeepAll(),
        ) as $entry) {
            if (str_starts_with($entry->path->basename() . '_', (string) $version . '_')) {
                throw MigrationException::directoryExists($entry->path->path());
            }
        }
    }

    private function writeFile(string $path, string $text, string $body): void
    {
        $this->filesystem
            ->writeTo(Path::from($path))
            ->append(sprintf($text, $this->configuration->migrationsNamespace, $body))
            ->close();
    }
}
