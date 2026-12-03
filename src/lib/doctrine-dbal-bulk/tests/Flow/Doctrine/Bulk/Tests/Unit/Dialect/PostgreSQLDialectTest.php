<?php

declare(strict_types=1);

namespace Flow\Doctrine\Bulk\Tests\Unit\Dialect;

use Doctrine\DBAL\DriverManager;
use Doctrine\DBAL\Platforms\PostgreSQLPlatform;
use Doctrine\DBAL\Types\Types;
use Flow\Doctrine\Bulk\BulkData;
use Flow\Doctrine\Bulk\Dialect\PostgreSQLDialect;
use Flow\Doctrine\Bulk\Dialect\PostgreSQLInsertOptions;
use Flow\Doctrine\Bulk\Dialect\PostgreSQLUpdateOptions;
use Flow\Doctrine\Bulk\TableDefinition;
use Generator;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\Attributes\TestWith;
use PHPUnit\Framework\TestCase;

final class PostgreSQLDialectTest extends TestCase
{
    /**
     * @return Generator<string, array{string, BulkData, null|PostgreSQLInsertOptions, string}>
     */
    public static function provide_insert_statements(): Generator
    {
        yield 'plain, reserved word' => [
            'orders',
            new BulkData([['id' => 1, 'order' => 'a']], ['id' => Types::INTEGER, 'order' => Types::STRING]),
            null,
            'INSERT INTO "orders" ("id","order") VALUES (?,?)',
        ];
        yield 'plain, reserved word, schema qualified table' => [
            'public.orders',
            new BulkData([['id' => 1, 'order' => 'a']], ['id' => Types::INTEGER, 'order' => Types::STRING]),
            null,
            'INSERT INTO "public"."orders" ("id","order") VALUES (?,?)',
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
            new PostgreSQLInsertOptions(conflictColumns: ['id']),
            'INSERT INTO "orders" ("id","order") VALUES (?,?) ON CONFLICT (id) DO UPDATE SET "id" = "excluded"."id","order" = "excluded"."order"',
        ];
        yield 'conflict columns, reserved word, schema qualified table' => [
            'public.orders',
            new BulkData([['id' => 1, 'order' => 'a']], ['id' => Types::INTEGER, 'order' => Types::STRING]),
            new PostgreSQLInsertOptions(conflictColumns: ['id']),
            'INSERT INTO "public"."orders" ("id","order") VALUES (?,?) ON CONFLICT (id) DO UPDATE SET "id" = "excluded"."id","order" = "excluded"."order"',
        ];
        yield 'conflict columns, dotted name' => [
            'orders',
            new BulkData([['id' => 1, 'a.b' => 'a']], ['id' => Types::INTEGER, 'a.b' => Types::STRING]),
            new PostgreSQLInsertOptions(conflictColumns: ['id']),
            'INSERT INTO "orders" ("id","a.b") VALUES (?,?) ON CONFLICT (id) DO UPDATE SET "id" = "excluded"."id","a.b" = "excluded"."a.b"',
        ];
        yield 'conflict columns with update columns preserving existing values, reserved word' => [
            'orders',
            new BulkData([['id' => 1, 'order' => 'a']], ['id' => Types::INTEGER, 'order' => Types::STRING]),
            new PostgreSQLInsertOptions(
                conflictColumns: ['id'],
                updateColumns: ['order'],
                preserveExistingValues: true,
            ),
            'INSERT INTO "orders" ("id","order") VALUES (?,?) ON CONFLICT (id) DO UPDATE SET "order" = COALESCE("excluded"."order", "orders"."order")',
        ];
        yield 'conflict columns with update columns preserving existing values, reserved word, schema qualified table' =>
            [
                'public.orders',
                new BulkData([['id' => 1, 'order' => 'a']], ['id' => Types::INTEGER, 'order' => Types::STRING]),
                new PostgreSQLInsertOptions(
                    conflictColumns: ['id'],
                    updateColumns: ['order'],
                    preserveExistingValues: true,
                ),
                'INSERT INTO "public"."orders" ("id","order") VALUES (?,?) ON CONFLICT (id) DO UPDATE SET "order" = COALESCE("excluded"."order", "public"."orders"."order")',
            ];
        yield 'conflict columns with update columns preserving existing values, dotted name' => [
            'orders',
            new BulkData([['id' => 1, 'a.b' => 'a']], ['id' => Types::INTEGER, 'a.b' => Types::STRING]),
            new PostgreSQLInsertOptions(conflictColumns: ['id'], updateColumns: ['a.b'], preserveExistingValues: true),
            'INSERT INTO "orders" ("id","a.b") VALUES (?,?) ON CONFLICT (id) DO UPDATE SET "a.b" = COALESCE("excluded"."a.b", "orders"."a.b")',
        ];
        yield 'constraint with update columns, reserved word' => [
            'orders',
            new BulkData([['id' => 1, 'order' => 'a']], ['id' => Types::INTEGER, 'order' => Types::STRING]),
            new PostgreSQLInsertOptions(constraint: 'orders_pkey', updateColumns: ['order']),
            'INSERT INTO "orders" ("id","order") VALUES (?,?) ON CONFLICT ON CONSTRAINT orders_pkey DO UPDATE SET "order" = "excluded"."order"',
        ];
        yield 'constraint with update columns, reserved word, schema qualified table' => [
            'public.orders',
            new BulkData([['id' => 1, 'order' => 'a']], ['id' => Types::INTEGER, 'order' => Types::STRING]),
            new PostgreSQLInsertOptions(constraint: 'orders_pkey', updateColumns: ['order']),
            'INSERT INTO "public"."orders" ("id","order") VALUES (?,?) ON CONFLICT ON CONSTRAINT orders_pkey DO UPDATE SET "order" = "excluded"."order"',
        ];
        yield 'constraint with update columns, dotted name' => [
            'orders',
            new BulkData([['id' => 1, 'a.b' => 'a']], ['id' => Types::INTEGER, 'a.b' => Types::STRING]),
            new PostgreSQLInsertOptions(constraint: 'orders_pkey', updateColumns: ['a.b']),
            'INSERT INTO "orders" ("id","a.b") VALUES (?,?) ON CONFLICT ON CONSTRAINT orders_pkey DO UPDATE SET "a.b" = "excluded"."a.b"',
        ];
        yield 'skip conflicts, reserved word' => [
            'orders',
            new BulkData([['id' => 1, 'order' => 'a']], ['id' => Types::INTEGER, 'order' => Types::STRING]),
            new PostgreSQLInsertOptions(skipConflicts: true),
            'INSERT INTO "orders" ("id","order") VALUES (?,?) ON CONFLICT DO NOTHING',
        ];
        yield 'skip conflicts, reserved word, schema qualified table' => [
            'public.orders',
            new BulkData([['id' => 1, 'order' => 'a']], ['id' => Types::INTEGER, 'order' => Types::STRING]),
            new PostgreSQLInsertOptions(skipConflicts: true),
            'INSERT INTO "public"."orders" ("id","order") VALUES (?,?) ON CONFLICT DO NOTHING',
        ];
        yield 'skip conflicts, dotted name' => [
            'orders',
            new BulkData([['id' => 1, 'a.b' => 'a']], ['id' => Types::INTEGER, 'a.b' => Types::STRING]),
            new PostgreSQLInsertOptions(skipConflicts: true),
            'INSERT INTO "orders" ("id","a.b") VALUES (?,?) ON CONFLICT DO NOTHING',
        ];
    }

    /**
     * @return Generator<string, array{string, BulkData, null|PostgreSQLUpdateOptions, string}>
     */
    public static function provide_update_statements(): Generator
    {
        yield 'all columns, reserved word' => [
            'orders',
            new BulkData([['id' => 1, 'order' => 'a']], ['id' => Types::INTEGER, 'order' => Types::STRING]),
            new PostgreSQLUpdateOptions(primaryKeyColumns: ['id']),
            'UPDATE "orders" as existing_table SET "order" = "excluded"."order" FROM (VALUES (CAST(? as INT),CAST(? as VARCHAR))) as excluded ("id","order") WHERE "existing_table"."id" = "excluded"."id"',
        ];
        yield 'all columns, reserved word, schema qualified table' => [
            'public.orders',
            new BulkData([['id' => 1, 'order' => 'a']], ['id' => Types::INTEGER, 'order' => Types::STRING]),
            new PostgreSQLUpdateOptions(primaryKeyColumns: ['id']),
            'UPDATE "public"."orders" as existing_table SET "order" = "excluded"."order" FROM (VALUES (CAST(? as INT),CAST(? as VARCHAR))) as excluded ("id","order") WHERE "existing_table"."id" = "excluded"."id"',
        ];
        yield 'all columns, dotted name' => [
            'orders',
            new BulkData([['id' => 1, 'a.b' => 'a']], ['id' => Types::INTEGER, 'a.b' => Types::STRING]),
            new PostgreSQLUpdateOptions(primaryKeyColumns: ['id']),
            'UPDATE "orders" as existing_table SET "a.b" = "excluded"."a.b" FROM (VALUES (CAST(? as INT),CAST(? as VARCHAR))) as excluded ("id","a.b") WHERE "existing_table"."id" = "excluded"."id"',
        ];
        yield 'update columns preserving existing values, reserved word' => [
            'orders',
            new BulkData([['id' => 1, 'order' => 'a']], ['id' => Types::INTEGER, 'order' => Types::STRING]),
            new PostgreSQLUpdateOptions(
                primaryKeyColumns: ['id'],
                updateColumns: ['order'],
                preserveExistingValues: true,
            ),
            'UPDATE "orders" as existing_table SET "order" = COALESCE("excluded"."order", "orders"."order") FROM (VALUES (CAST(? as INT),CAST(? as VARCHAR))) as excluded ("id","order") WHERE "existing_table"."id" = "excluded"."id"',
        ];
        yield 'update columns preserving existing values, reserved word, schema qualified table' => [
            'public.orders',
            new BulkData([['id' => 1, 'order' => 'a']], ['id' => Types::INTEGER, 'order' => Types::STRING]),
            new PostgreSQLUpdateOptions(
                primaryKeyColumns: ['id'],
                updateColumns: ['order'],
                preserveExistingValues: true,
            ),
            'UPDATE "public"."orders" as existing_table SET "order" = COALESCE("excluded"."order", "public"."orders"."order") FROM (VALUES (CAST(? as INT),CAST(? as VARCHAR))) as excluded ("id","order") WHERE "existing_table"."id" = "excluded"."id"',
        ];
        yield 'update columns preserving existing values, dotted name' => [
            'orders',
            new BulkData([['id' => 1, 'a.b' => 'a']], ['id' => Types::INTEGER, 'a.b' => Types::STRING]),
            new PostgreSQLUpdateOptions(
                primaryKeyColumns: ['id'],
                updateColumns: ['a.b'],
                preserveExistingValues: true,
            ),
            'UPDATE "orders" as existing_table SET "a.b" = COALESCE("excluded"."a.b", "orders"."a.b") FROM (VALUES (CAST(? as INT),CAST(? as VARCHAR))) as excluded ("id","a.b") WHERE "existing_table"."id" = "excluded"."id"',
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
            'DELETE FROM "orders" WHERE ("id", "order") IN ((CAST(? as INT),CAST(? as VARCHAR)))',
        ];
        yield 'reserved word, schema qualified table' => [
            'public.orders',
            new BulkData([['id' => 1, 'order' => 'a']], ['id' => Types::INTEGER, 'order' => Types::STRING]),
            'DELETE FROM "public"."orders" WHERE ("id", "order") IN ((CAST(? as INT),CAST(? as VARCHAR)))',
        ];
        yield 'dotted name' => [
            'orders',
            new BulkData([['id' => 1, 'a.b' => 'a']], ['id' => Types::INTEGER, 'a.b' => Types::STRING]),
            'DELETE FROM "orders" WHERE ("id", "a.b") IN ((CAST(? as INT),CAST(? as VARCHAR)))',
        ];
    }

    #[DataProvider('provide_delete_statements')]
    public function test_prepare_delete(string $table, BulkData $rows, string $sql): void
    {
        $connection = DriverManager::getConnection(['driver' => 'pdo_pgsql', 'serverVersion' => '16.0']);

        static::assertSame($sql, new PostgreSQLDialect($connection->getDatabasePlatform())->prepareDelete(
            new TableDefinition($table, $connection),
            $rows,
        ));
    }

    #[DataProvider('provide_insert_statements')]
    public function test_prepare_insert(
        string $table,
        BulkData $rows,
        ?PostgreSQLInsertOptions $options,
        string $sql,
    ): void {
        $connection = DriverManager::getConnection(['driver' => 'pdo_pgsql', 'serverVersion' => '16.0']);

        static::assertSame($sql, new PostgreSQLDialect($connection->getDatabasePlatform())->prepareInsert(
            new TableDefinition($table, $connection),
            $rows,
            $options,
        ));
    }

    #[DataProvider('provide_update_statements')]
    public function test_prepare_update(
        string $table,
        BulkData $rows,
        ?PostgreSQLUpdateOptions $options,
        string $sql,
    ): void {
        $connection = DriverManager::getConnection(['driver' => 'pdo_pgsql', 'serverVersion' => '16.0']);

        static::assertSame($sql, new PostgreSQLDialect($connection->getDatabasePlatform())->prepareUpdate(
            new TableDefinition($table, $connection),
            $rows,
            $options,
        ));
    }

    #[TestWith(['orders', '"orders"'])]
    #[TestWith(['Orders', '"Orders"'])]
    #[TestWith(['order', '"order"'])]
    #[TestWith(['public.Orders', '"public"."Orders"'])]
    #[TestWith(['"my.table"', '"my.table"'])]
    public function test_quoted_table_name_is_the_exact_name(string $table, string $quotedName): void
    {
        static::assertSame(
            $quotedName,
            new TableDefinition($table, DriverManager::getConnection([
                'driver' => 'pdo_pgsql',
                'serverVersion' => '16.0',
            ]))->quotedName(),
        );
    }

    public function test_max_bind_parameters(): void
    {
        static::assertSame(65_535, new PostgreSQLDialect(new PostgreSQLPlatform())->maxBindParameters());
    }
}
