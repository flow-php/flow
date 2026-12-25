<?php

declare(strict_types=1);

namespace Flow\PostgreSql\Migrations\Tests\Unit\Generator;

use Flow\PostgreSql\Migrations\Exception\MigrationException;
use Flow\PostgreSql\Migrations\Generator\DiffMigrationGenerator;
use Flow\PostgreSql\Migrations\Tests\Double\FakeCatalogProvider;
use Flow\PostgreSql\Migrations\Tests\Double\SpyMigrationGenerator;
use Flow\PostgreSql\Migrations\Version;
use Flow\PostgreSql\QueryBuilder\Schema\ColumnType;
use Flow\PostgreSql\Schema\Catalog;
use Flow\PostgreSql\Schema\Column;
use Flow\PostgreSql\Schema\Diff\CatalogComparator;
use Flow\PostgreSql\Schema\Schema;
use Flow\PostgreSql\Schema\Table;
use PHPUnit\Framework\TestCase;

use function implode;

final class DiffMigrationGeneratorTest extends TestCase
{
    public function test_does_not_generate_rollback_when_disabled(): void
    {
        $source = new Catalog([]);
        $target = new Catalog([
            new Schema('public', [
                new Table('public', 'users', [
                    new Column('id', ColumnType::integer(), false),
                ]),
            ]),
        ]);

        $version = Version::fromString('20260403120000');
        $spy = new SpyMigrationGenerator($version);

        $diffGenerator = new DiffMigrationGenerator(
            new FakeCatalogProvider($source),
            new FakeCatalogProvider($target),
            CatalogComparator::create(),
            $spy,
            generateRollback: false,
        );

        $diffGenerator->generate('create_users');

        static::assertNotEmpty($spy->lastUpSql);
        static::assertNull($spy->lastDownSql);
    }

    public function test_does_not_throw_when_no_changes_and_allow_empty_is_true(): void
    {
        $catalog = new Catalog([]);
        $spy = new SpyMigrationGenerator(Version::fromString('20260403120000'));

        $diffGenerator = new DiffMigrationGenerator(
            new FakeCatalogProvider($catalog),
            new FakeCatalogProvider($catalog),
            CatalogComparator::create(),
            $spy,
        );

        $result = $diffGenerator->generate('empty_migration', allowEmpty: true);

        static::assertTrue($result->equals(Version::fromString('20260403120000')));
        static::assertSame([], $spy->lastUpSql);
        static::assertSame([], $spy->lastDownSql);
    }

    public function test_drop_if_exists_override_threads_into_generated_sql(): void
    {
        $source = new Catalog([
            new Schema('public', [
                new Table('public', 'users', [
                    new Column('id', ColumnType::integer(), false),
                ]),
            ]),
        ]);
        $target = new Catalog([new Schema('public', [])]);

        $spy = new SpyMigrationGenerator(Version::fromString('20260403120000'));

        $diffGenerator = new DiffMigrationGenerator(
            new FakeCatalogProvider($source),
            new FakeCatalogProvider($target),
            CatalogComparator::create(),
            $spy,
        );

        $diffGenerator->generate('drop_users', dropIfExists: true);

        $upSqlJoined = implode(' ', $spy->lastUpSql ?? []);
        static::assertStringContainsString('DROP TABLE IF EXISTS public.users', $upSqlJoined);
    }

    public function test_from_empty_schema_uses_empty_catalog_as_source(): void
    {
        $sourceCatalogWithData = new Catalog([
            new Schema('public', [
                new Table('public', 'existing_table', [
                    new Column('id', ColumnType::integer(), false),
                ]),
            ]),
        ]);

        $target = new Catalog([
            new Schema('public', [
                new Table('public', 'existing_table', [
                    new Column('id', ColumnType::integer(), false),
                ]),
                new Table('public', 'new_table', [
                    new Column('id', ColumnType::integer(), false),
                ]),
            ]),
        ]);

        $version = Version::fromString('20260403120000');
        $spy = new SpyMigrationGenerator($version);

        $diffGenerator = new DiffMigrationGenerator(
            new FakeCatalogProvider($sourceCatalogWithData),
            new FakeCatalogProvider($target),
            CatalogComparator::create(),
            $spy,
        );

        $diffGenerator->generate('initial_schema', fromEmptySchema: true);

        $upSqlJoined = implode(' ', $spy->lastUpSql ?? []);
        static::assertStringContainsString('new_table', $upSqlJoined);
        static::assertStringContainsString('existing_table', $upSqlJoined);
    }

    public function test_generated_sql_content_comes_from_catalog_diff(): void
    {
        $source = new Catalog([]);
        $target = new Catalog([
            new Schema('public', [
                new Table('public', 'users', [
                    new Column('id', ColumnType::integer(), false),
                    new Column('name', ColumnType::text(), true),
                ]),
            ]),
        ]);

        $version = Version::fromString('20260403120000');
        $spy = new SpyMigrationGenerator($version);

        $diffGenerator = new DiffMigrationGenerator(
            new FakeCatalogProvider($source),
            new FakeCatalogProvider($target),
            CatalogComparator::create(),
            $spy,
        );

        $diffGenerator->generate('create_users');

        $upSqlJoined = implode(' ', $spy->lastUpSql ?? []);
        $downSqlJoined = implode(' ', $spy->lastDownSql ?? []);
        static::assertStringContainsString('CREATE', $upSqlJoined);
        static::assertStringContainsString('users', $upSqlJoined);
        static::assertStringContainsString('DROP', $downSqlJoined);
    }

    public function test_generates_migration_when_diff_has_changes(): void
    {
        $source = new Catalog([]);
        $target = new Catalog([
            new Schema('public', [
                new Table('public', 'users', [
                    new Column('id', ColumnType::integer(), false),
                ]),
            ]),
        ]);

        $version = Version::fromString('20260403120000');
        $spy = new SpyMigrationGenerator($version);

        $diffGenerator = new DiffMigrationGenerator(
            new FakeCatalogProvider($source),
            new FakeCatalogProvider($target),
            CatalogComparator::create(),
            $spy,
        );

        $result = $diffGenerator->generate('create_users');

        static::assertTrue($result->equals($version));
        static::assertSame('create_users', $spy->lastSchemaName);
        static::assertNotEmpty($spy->lastUpSql);
        static::assertNotEmpty($spy->lastDownSql);
    }

    public function test_throws_when_no_changes_detected_and_allow_empty_is_false(): void
    {
        $catalog = new Catalog([]);

        $diffGenerator = new DiffMigrationGenerator(
            new FakeCatalogProvider($catalog),
            new FakeCatalogProvider($catalog),
            CatalogComparator::create(),
            new SpyMigrationGenerator(Version::fromString('20260403120000')),
        );

        $this->expectException(MigrationException::class);
        $this->expectExceptionMessageIsOrContains('No changes detected');

        $diffGenerator->generate('empty_migration');
    }

    public function test_from_empty_schema_rolls_back_the_objects_of_the_target(): void
    {
        $catalog = new Catalog([
            new Schema('public', [new Table('public', 'users', [new Column('id', ColumnType::integer(), false)])]),
        ]);
        $spy = new SpyMigrationGenerator(Version::fromString('20260403120000'));

        new DiffMigrationGenerator(
            new FakeCatalogProvider($catalog),
            new FakeCatalogProvider($catalog),
            CatalogComparator::create(),
            $spy,
        )->generate('baseline', fromEmptySchema: true);

        static::assertSame(
            ['CREATE SCHEMA IF NOT EXISTS public', 'CREATE TABLE public.users (id int NOT NULL)'],
            $spy->lastUpSql,
        );
        static::assertSame(['DROP TABLE public.users CASCADE'], $spy->lastDownSql);
    }

    public function test_from_empty_schema_rollback_ignores_the_other_tables_of_the_server(): void
    {
        $spy = new SpyMigrationGenerator(Version::fromString('20260403120000'));

        new DiffMigrationGenerator(
            new FakeCatalogProvider(new Catalog([
                new Schema('public', [
                    new Table('public', 'users', [new Column('id', ColumnType::integer(), false)]),
                    new Table('public', 'legacy', [new Column('id', ColumnType::integer(), false)]),
                ]),
            ])),
            new FakeCatalogProvider(new Catalog([
                new Schema('public', [new Table('public', 'users', [new Column('id', ColumnType::integer(), false)])]),
            ])),
            CatalogComparator::create(),
            $spy,
        )->generate('baseline', fromEmptySchema: true);

        static::assertSame(['DROP TABLE public.users CASCADE'], $spy->lastDownSql);
    }
}
