<?php

declare(strict_types=1);

namespace Flow\Doctrine\Bulk\Tests\Unit\Dialect;

use Doctrine\DBAL\DriverManager;
use Doctrine\DBAL\Platforms\SQLitePlatform;
use Doctrine\DBAL\Types\Types;
use Flow\Doctrine\Bulk\BulkData;
use Flow\Doctrine\Bulk\Dialect\SqliteDialect;
use Flow\Doctrine\Bulk\Dialect\SqliteInsertOptions;
use Flow\Doctrine\Bulk\Dialect\SqliteUpdateOptions;
use Flow\Doctrine\Bulk\Exception\RuntimeException;
use Flow\Doctrine\Bulk\TableDefinition;
use Generator;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\Attributes\TestWith;
use PHPUnit\Framework\TestCase;

final class SqliteDialectTest extends TestCase
{
    /**
     * @return Generator<string, array{string, BulkData, null|SqliteInsertOptions, string}>
     */
    public static function provide_insert_statements(): Generator
    {
        yield 'plain, reserved word' => [
            'orders',
            new BulkData([['id' => 1, 'order' => 'a']], ['id' => Types::INTEGER, 'order' => Types::STRING]),
            null,
            'INSERT INTO "orders" ("id","order") VALUES (?,?)',
        ];
        yield 'plain, dotted name' => [
            'orders',
            new BulkData([['id' => 1, 'a.b' => 'a']], ['id' => Types::INTEGER, 'a.b' => Types::STRING]),
            null,
            'INSERT INTO "orders" ("id","a.b") VALUES (?,?)',
        ];
        yield 'conflict columns, reserved word' => [
            'orders',
            new BulkData([['id' => 1, 'order' => 'a']], ['id' => Types::INTEGER, 'order' => Types::STRING]),
            new SqliteInsertOptions(conflictColumns: ['id']),
            'INSERT INTO "orders" ("id","order") VALUES (?,?) ON CONFLICT (id) DO UPDATE SET "id" = "excluded"."id","order" = "excluded"."order"',
        ];
        yield 'conflict columns, dotted name' => [
            'orders',
            new BulkData([['id' => 1, 'a.b' => 'a']], ['id' => Types::INTEGER, 'a.b' => Types::STRING]),
            new SqliteInsertOptions(conflictColumns: ['id']),
            'INSERT INTO "orders" ("id","a.b") VALUES (?,?) ON CONFLICT (id) DO UPDATE SET "id" = "excluded"."id","a.b" = "excluded"."a.b"',
        ];
        yield 'conflict columns with update columns preserving existing values, reserved word' => [
            'orders',
            new BulkData([['id' => 1, 'order' => 'a']], ['id' => Types::INTEGER, 'order' => Types::STRING]),
            new SqliteInsertOptions(conflictColumns: ['id'], updateColumns: ['order'], preserveExistingValues: true),
            'INSERT INTO "orders" ("id","order") VALUES (?,?) ON CONFLICT (id) DO UPDATE SET "order" = COALESCE("excluded"."order", "orders"."order")',
        ];
        yield 'conflict columns with update columns preserving existing values, dotted name' => [
            'orders',
            new BulkData([['id' => 1, 'a.b' => 'a']], ['id' => Types::INTEGER, 'a.b' => Types::STRING]),
            new SqliteInsertOptions(conflictColumns: ['id'], updateColumns: ['a.b'], preserveExistingValues: true),
            'INSERT INTO "orders" ("id","a.b") VALUES (?,?) ON CONFLICT (id) DO UPDATE SET "a.b" = COALESCE("excluded"."a.b", "orders"."a.b")',
        ];
        yield 'skip conflicts, reserved word' => [
            'orders',
            new BulkData([['id' => 1, 'order' => 'a']], ['id' => Types::INTEGER, 'order' => Types::STRING]),
            new SqliteInsertOptions(skipConflicts: true),
            'INSERT INTO "orders" ("id","order") VALUES (?,?) ON CONFLICT DO NOTHING',
        ];
        yield 'skip conflicts, dotted name' => [
            'orders',
            new BulkData([['id' => 1, 'a.b' => 'a']], ['id' => Types::INTEGER, 'a.b' => Types::STRING]),
            new SqliteInsertOptions(skipConflicts: true),
            'INSERT INTO "orders" ("id","a.b") VALUES (?,?) ON CONFLICT DO NOTHING',
        ];
    }

    /**
     * @return Generator<string, array{string, BulkData, null|SqliteUpdateOptions, string}>
     */
    public static function provide_update_statements(): Generator
    {
        yield 'replace, reserved word' => [
            'orders',
            new BulkData([['id' => 1, 'order' => 'a']], ['id' => Types::INTEGER, 'order' => Types::STRING]),
            null,
            'REPLACE INTO "orders" ("id","order") VALUES (?,?)',
        ];
        yield 'replace, dotted name' => [
            'orders',
            new BulkData([['id' => 1, 'a.b' => 'a']], ['id' => Types::INTEGER, 'a.b' => Types::STRING]),
            null,
            'REPLACE INTO "orders" ("id","a.b") VALUES (?,?)',
        ];
    }

    /**
     * @return Generator<string, array{string, BulkData, string}>
     */
    public static function provide_delete_statements(): Generator
    {
        yield 'reserved word' => [
            'orders',
            new BulkData([['id' => 1, 'order' => 'a']], ['id' => Types::INTEGER, 'order' => Types::STRING]),
            'DELETE FROM "orders" WHERE ("id", "order") IN ((?,?))',
        ];
        yield 'dotted name' => [
            'orders',
            new BulkData([['id' => 1, 'a.b' => 'a']], ['id' => Types::INTEGER, 'a.b' => Types::STRING]),
            'DELETE FROM "orders" WHERE ("id", "a.b") IN ((?,?))',
        ];
    }

    #[DataProvider('provide_delete_statements')]
    public function test_prepare_delete(string $table, BulkData $rows, string $sql): void
    {
        $connection = DriverManager::getConnection(['driver' => 'sqlite3', 'memory' => true]);

        static::assertSame($sql, new SqliteDialect($connection->getDatabasePlatform())->prepareDelete(
            new TableDefinition($table, $connection),
            $rows,
        ));
    }

    #[DataProvider('provide_insert_statements')]
    public function test_prepare_insert(string $table, BulkData $rows, ?SqliteInsertOptions $options, string $sql): void
    {
        $connection = DriverManager::getConnection(['driver' => 'sqlite3', 'memory' => true]);

        static::assertSame($sql, new SqliteDialect($connection->getDatabasePlatform())->prepareInsert(
            new TableDefinition($table, $connection),
            $rows,
            $options,
        ));
    }

    #[DataProvider('provide_update_statements')]
    public function test_prepare_update(string $table, BulkData $rows, ?SqliteUpdateOptions $options, string $sql): void
    {
        $connection = DriverManager::getConnection(['driver' => 'sqlite3', 'memory' => true]);

        static::assertSame($sql, new SqliteDialect($connection->getDatabasePlatform())->prepareUpdate(
            new TableDefinition($table, $connection),
            $rows,
            $options,
        ));
    }

    #[TestWith(['orders', '"orders"'])]
    #[TestWith(['Orders', '"Orders"'])]
    #[TestWith(['order', '"order"'])]
    #[TestWith(['"my.table"', '"my.table"'])]
    public function test_quoted_table_name_is_the_exact_name(string $table, string $quotedName): void
    {
        static::assertSame(
            $quotedName,
            new TableDefinition($table, DriverManager::getConnection([
                'driver' => 'sqlite3',
                'memory' => true,
            ]))->quotedName(),
        );
    }

    public function test_schema_qualified_table_name_is_refused(): void
    {
        $this->expectException(RuntimeException::class);
        $this->expectExceptionMessageIsOrContains(
            'Table "main.orders" has the schema qualifier "main", but this database platform does not support schemas. Pass the table name without "main.".',
        );

        new TableDefinition('main.orders', DriverManager::getConnection([
            'driver' => 'sqlite3',
            'memory' => true,
        ]))->quotedName();
    }

    public function test_max_bind_parameters(): void
    {
        static::assertSame(32_766, new SqliteDialect(new SQLitePlatform())->maxBindParameters());
    }
}
