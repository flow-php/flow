<?php

declare(strict_types=1);

namespace Flow\ClickHouse\Tests\Unit\Migrations\Generator;

use Flow\ClickHouse\Client\QuerySummary;
use Flow\ClickHouse\Exception\MigrationException;
use Flow\ClickHouse\Migrations\Configuration;
use Flow\ClickHouse\Migrations\Generator\FilesystemMigrationGenerator;
use Flow\ClickHouse\Migrations\MigrationContext;
use Flow\ClickHouse\Migrations\Repository\FilesystemMigrationRepository;
use Flow\ClickHouse\Migrations\VersionGenerator\TimestampVersionGenerator;
use Flow\ClickHouse\Tests\Context\TemporaryDirectory;
use Flow\ClickHouse\Tests\Double\ScriptedTransport;
use PHPUnit\Framework\Attributes\TestWith;
use PHPUnit\Framework\TestCase;

use function array_column;
use function file_get_contents;
use function Flow\ClickHouse\DSL\clickhouse_catalog;
use function Flow\ClickHouse\DSL\clickhouse_client;
use function Flow\ClickHouse\DSL\clickhouse_manual_catalog_provider;
use function Flow\Filesystem\DSL\native_local_filesystem;
use function Flow\Filesystem\DSL\path;
use function mkdir;
use function scandir;

final class FilesystemMigrationGeneratorTest extends TestCase
{
    // a format of digits only is a fixed version
    private const string VERSION = '20270104120000';

    public function configuration(string $directory, bool $generateRollback = true): Configuration
    {
        return new Configuration(
            clickhouse_client(new ScriptedTransport()),
            clickhouse_manual_catalog_provider(clickhouse_catalog([])),
            $directory,
            'App\\Migrations',
            generateRollback: $generateRollback,
        );
    }

    public function generator(Configuration $configuration): FilesystemMigrationGenerator
    {
        return new FilesystemMigrationGenerator(
            $configuration,
            new TimestampVersionGenerator(self::VERSION),
            native_local_filesystem(),
        );
    }

    public function test_the_text_of_a_schema_migration(): void
    {
        $directory = new TemporaryDirectory();

        try {
            static::assertSame(
                self::VERSION,
                (string) $this->generator($this->configuration($directory->path))->generateSchemaMigration(
                    'add_note',
                    ["CREATE TABLE t (\n    id UInt64\n)", 'ALTER TABLE t ADD COLUMN note String'],
                    ['DROP TABLE t'],
                )->version,
            );
            static::assertSame(<<<'PHP'
                <?php

                declare(strict_types=1);

                namespace App\Migrations;

                use Flow\ClickHouse\Migrations\Migration;
                use Flow\ClickHouse\Migrations\MigrationContext;

                return new class implements Migration {
                    public function migrate(MigrationContext $context): void
                    {
                        $context->client->execute(<<<'SQL'
                            CREATE TABLE t (
                                id UInt64
                            )
                            SQL);
                        $context->client->execute(<<<'SQL'
                            ALTER TABLE t ADD COLUMN note String
                            SQL);
                    }
                };

                PHP, file_get_contents($directory->path . '/20270104120000_add_note/migration.php'));
            static::assertSame(<<<'PHP'
                <?php

                declare(strict_types=1);

                namespace App\Migrations;

                use Flow\ClickHouse\Migrations\MigrationContext;
                use Flow\ClickHouse\Migrations\Rollback;

                return new class implements Rollback {
                    public function rollback(MigrationContext $context): void
                    {
                        $context->client->execute(<<<'SQL'
                            DROP TABLE t
                            SQL);
                    }
                };

                PHP, file_get_contents($directory->path . '/20270104120000_add_note/rollback.php'));
        } finally {
            $directory->cleanUp();
        }
    }

    public function test_the_text_of_a_data_migration(): void
    {
        $directory = new TemporaryDirectory();

        try {
            $this->generator($this->configuration($directory->path))->generateDataMigration();

            static::assertSame(<<<'PHP'
                <?php

                declare(strict_types=1);

                namespace App\Migrations;

                use Flow\ClickHouse\Migrations\Migration;
                use Flow\ClickHouse\Migrations\MigrationContext;

                return new class implements Migration {
                    public function migrate(MigrationContext $context): void
                    {
                        // TODO: implement
                    }
                };

                PHP, file_get_contents($directory->path . '/20270104120000/migration.php'));
            static::assertSame(<<<'PHP'
                <?php

                declare(strict_types=1);

                namespace App\Migrations;

                use Flow\ClickHouse\Migrations\MigrationContext;
                use Flow\ClickHouse\Migrations\Rollback;

                return new class implements Rollback {
                    public function rollback(MigrationContext $context): void
                    {
                        // TODO: implement
                    }
                };

                PHP, file_get_contents($directory->path . '/20270104120000/rollback.php'));
        } finally {
            $directory->cleanUp();
        }
    }

    public function test_a_data_migration_without_a_rollback(): void
    {
        $directory = new TemporaryDirectory();

        try {
            $generated = $this->generator($this->configuration(
                $directory->path,
                generateRollback: false,
            ))->generateDataMigration('seed');

            static::assertSame(['.', '..', 'migration.php'], scandir($directory->path . '/20270104120000_seed'));
            static::assertSame($directory->path . '/20270104120000_seed/migration.php', $generated->migration->path());
            static::assertNull($generated->rollback);
        } finally {
            $directory->cleanUp();
        }
    }

    public function test_result_names_the_version_and_the_two_written_files(): void
    {
        $directory = new TemporaryDirectory();

        try {
            $generated = $this->generator($this->configuration($directory->path))->generateSchemaMigration(
                'add_note',
                ['SELECT 1'],
                ['SELECT 2'],
            );

            static::assertSame(self::VERSION, (string) $generated->version);
            static::assertSame(
                $directory->path . '/' . self::VERSION . '_add_note/migration.php',
                $generated->migration->path(),
            );
            static::assertSame(
                $directory->path . '/' . self::VERSION . '_add_note/rollback.php',
                $generated->rollback?->path(),
            );
        } finally {
            $directory->cleanUp();
        }
    }

    public function test_every_statement_comes_back_byte_for_byte(): void
    {
        $statements = [
            "SELECT 'it''s'",
            "SELECT '\\\\''",
            "SELECT '\\'",
            'SELECT 1 \\',
            'SELECT $x, {$y}, ${z}, $context->client',
            "SELECT\n  1,\n      2,\n3",
            "SELECT 1\n\n\n, 2",
            "SELECT\nSQL\n",
            "SELECT '\n    SQL;\nSQL_1);'",
            "SELECT\n\tSQL\n\t\t1",
            "SELECT 1\n",
            "\n  SELECT 1  \n \n",
            "SELECT\r\n1\r\n",
            "SELECT\r1\r",
            "SELECT\rSQL\r2",
            "SELECT '<?php ?>' -- */ żółć",
            '',
        ];
        $directory = new TemporaryDirectory();

        try {
            $configuration = $this->configuration($directory->path);
            $migration = new FilesystemMigrationRepository(
                native_local_filesystem(),
                path($directory->path),
                $configuration,
            )->get($this->generator($configuration)->generateSchemaMigration('all', $statements, $statements)->version);
            $transport = new ScriptedTransport();

            foreach ([...$statements, ...$statements] as $_) {
                $transport->willSummarize(new QuerySummary(null, 0, 0, 0, 0));
            }

            $context = new MigrationContext(clickhouse_client($transport));
            $migration->migration->migrate($context);
            $migration->rollback?->rollback($context);

            static::assertSame([...$statements, ...$statements], array_column($transport->queries, 'sql'));
        } finally {
            $directory->cleanUp();
        }
    }

    public function test_no_way_back_writes_no_rollback(): void
    {
        $directory = new TemporaryDirectory();

        try {
            $this->generator($this->configuration($directory->path))->generateSchemaMigration('up', ['SELECT 1']);

            static::assertSame(['.', '..', 'migration.php'], scandir($directory->path . '/20270104120000_up'));
        } finally {
            $directory->cleanUp();
        }
    }

    public function test_an_empty_way_back_writes_a_rollback_without_statements(): void
    {
        $directory = new TemporaryDirectory();

        try {
            $this->generator($this->configuration($directory->path))->generateSchemaMigration('up', ['SELECT 1'], []);

            static::assertStringEndsWith(
                "    public function rollback(MigrationContext \$context): void\n    {\n    }\n};\n",
                (string) file_get_contents($directory->path . '/20270104120000_up/rollback.php'),
            );
        } finally {
            $directory->cleanUp();
        }
    }

    #[TestWith([null])]
    #[TestWith(['add_note'])]
    public function test_a_version_with_an_underscore_is_refused(?string $name): void
    {
        $directory = new TemporaryDirectory();

        try {
            $generator = new FilesystemMigrationGenerator(
                $this->configuration($directory->path),
                new TimestampVersionGenerator('20270104_120000'),
                native_local_filesystem(),
            );

            try {
                $generator->generateSchemaMigration($name, ['SELECT 1'], ['SELECT 2']);
                static::fail('The version with "_" was not refused.');
            } catch (MigrationException $e) {
                static::assertSame(
                    'Migration version "20270104_120000" has "_". The directory name separates the version from the name at the first "_". Use a version format without "_", for example "YmdHis".',
                    $e->getMessage(),
                );
            }

            static::assertSame(['.', '..'], scandir($directory->path));
        } finally {
            $directory->cleanUp();
        }
    }

    #[TestWith(['../x'])]
    #[TestWith(['a/b'])]
    #[TestWith(['..'])]
    #[TestWith(['a b'])]
    #[TestWith(["a\n"])]
    #[TestWith([''])]
    public function test_a_name_that_is_refused(string $name): void
    {
        $directory = new TemporaryDirectory();

        try {
            $generator = $this->generator($this->configuration($directory->path));
            $messages = [];

            foreach ([
                static fn() => $generator->generateDataMigration($name),
                static fn() => $generator->generateSchemaMigration($name, ['SELECT 1']),
            ] as $generate) {
                try {
                    $generate();
                } catch (MigrationException $e) {
                    $messages[] = $e->getMessage();
                }
            }

            $message = 'Migration name "' . $name . '" can have only letters, digits and "_".';
            static::assertSame([$message, $message], $messages);
            static::assertSame(['.', '..'], scandir($directory->path));
        } finally {
            $directory->cleanUp();
        }
    }

    #[TestWith(['20270104120000_add_note'])]
    #[TestWith(['20270104120000_another_name'])]
    #[TestWith(['20270104120000'])]
    public function test_a_version_that_exists_is_never_overwritten(string $existing): void
    {
        $directory = new TemporaryDirectory();

        try {
            mkdir($directory->path . '/' . $existing);

            try {
                $this->generator($this->configuration($directory->path))->generateSchemaMigration('add_note', [
                    'SELECT 1',
                ]);
                static::fail('The version was written twice.');
            } catch (MigrationException $e) {
                static::assertSame(
                    'Migration directory "'
                    . $directory->path
                    . '/'
                    . $existing
                    . '" exists already, and Flow never overwrites a migration. Generate it again for a new version, or remove the directory.',
                    $e->getMessage(),
                );
            }

            static::assertSame(['.', '..', $existing], scandir($directory->path));
            static::assertSame(['.', '..'], scandir($directory->path . '/' . $existing));
        } finally {
            $directory->cleanUp();
        }
    }
}
