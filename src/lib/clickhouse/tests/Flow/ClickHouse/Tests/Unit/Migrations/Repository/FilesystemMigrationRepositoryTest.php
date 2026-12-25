<?php

declare(strict_types=1);

namespace Flow\ClickHouse\Tests\Unit\Migrations\Repository;

use Flow\ClickHouse\Exception\MigrationException;
use Flow\ClickHouse\Migrations\Configuration;
use Flow\ClickHouse\Migrations\Repository\FilesystemMigrationRepository;
use Flow\ClickHouse\Migrations\Version;
use Flow\ClickHouse\Tests\Context\TemporaryDirectory;
use Flow\ClickHouse\Tests\Double\ScriptedTransport;
use PHPUnit\Framework\Attributes\TestWith;
use PHPUnit\Framework\TestCase;

use function dirname;
use function file_put_contents;
use function Flow\ClickHouse\DSL\clickhouse_catalog;
use function Flow\ClickHouse\DSL\clickhouse_client;
use function Flow\ClickHouse\DSL\clickhouse_manual_catalog_provider;
use function Flow\Filesystem\DSL\native_local_filesystem;
use function Flow\Filesystem\DSL\path;
use function mkdir;
use function sprintf;

final class FilesystemMigrationRepositoryTest extends TestCase
{
    public function repository(
        string $directory,
        string $migrationFileName = 'migration.php',
    ): FilesystemMigrationRepository {
        return new FilesystemMigrationRepository(
            native_local_filesystem(),
            path($directory),
            new Configuration(
                clickhouse_client(new ScriptedTransport()),
                clickhouse_manual_catalog_provider(clickhouse_catalog([])),
                $directory,
                'App\\Migrations',
                migrationFileName: $migrationFileName,
            ),
        );
    }

    public function test_all_migrations_in_the_order_of_their_versions(): void
    {
        $migrations = [];

        foreach ($this->repository(dirname(__DIR__, 3) . '/Fixtures/migrations')->all() as $migration) {
            $migrations[] = [(string) $migration->version, $migration->name, $migration->rollback !== null];
        }

        static::assertSame(
            [
                ['20270101120000', 'create_orders',  true],
                ['20270102120000', 'seed_orders',    true],
                ['20270103120000', 'add_note',       false],
                ['20270104120000', '20270104120000', false],
            ],
            $migrations,
        );
    }

    public function test_one_version(): void
    {
        $repository = $this->repository(dirname(__DIR__, 3) . '/Fixtures/migrations');
        $version = Version::fromString('20270102120000');

        static::assertTrue($repository->has($version));
        static::assertSame('seed_orders', $repository->get($version)->name);
        static::assertFalse($repository->has(Version::fromString('20270105120000')));

        $this->expectException(MigrationException::class);
        $this->expectExceptionMessageIs('Migration version "20270105120000" not found.');

        $repository->get(Version::fromString('20270105120000'));
    }

    public function test_a_directory_that_does_not_exist_has_no_migrations(): void
    {
        static::assertTrue(
            $this
                ->repository(__DIR__ . '/missing')
                ->all()
                ->isEmpty(),
        );
    }

    public function test_a_directory_that_is_not_local(): void
    {
        $this->expectException(MigrationException::class);
        $this->expectExceptionMessageIs(
            'Migrations are PHP files and must be on a local disk, "s3://bucket/migrations" is not.',
        );

        $this->repository('s3://bucket/migrations');
    }

    /**
     * @param array<string, string> $files
     */
    #[TestWith([[], 'Migration directory "%s" must contain up.php.'])]
    #[TestWith([['up.php' => 'return 1;'], 'Migration file "%s/up.php" must return an instance of Migration.'])]
    #[TestWith([
        [
            'up.php' => 'return new \Flow\ClickHouse\Tests\Double\SpyMigration();',
            'rollback.php' => 'return new \Flow\ClickHouse\Tests\Double\SpyMigration();',
        ],
        'Rollback file "%s/rollback.php" must return an instance of Rollback.',
    ])]
    public function test_a_directory_without_a_valid_migration(array $files, string $message): void
    {
        $directory = new TemporaryDirectory();

        try {
            $migration = $directory->path . '/20270101120000_test';
            mkdir($migration);

            foreach ($files as $name => $code) {
                file_put_contents($migration . '/' . $name, '<?php ' . $code);
            }

            $this->expectException(MigrationException::class);
            $this->expectExceptionMessageIs(sprintf($message, $migration));

            $this->repository($directory->path, 'up.php')->all();
        } finally {
            $directory->cleanUp();
        }
    }
}
