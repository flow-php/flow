<?php

declare(strict_types=1);

namespace Flow\Doctrine\Bulk\Tests\Unit\Dialect;

use Doctrine\DBAL\DriverManager;
use Doctrine\DBAL\Platforms\MySQLPlatform;
use Doctrine\DBAL\Types\Types;
use Flow\Doctrine\Bulk\BulkData;
use Flow\Doctrine\Bulk\Dialect\MySQLDialect;
use Flow\Doctrine\Bulk\Dialect\MySQLInsertOptions;
use Flow\Doctrine\Bulk\Dialect\MySQLUpdateOptions;
use Flow\Doctrine\Bulk\Exception\RuntimeException;
use Flow\Doctrine\Bulk\TableDefinition;
use Generator;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\Attributes\TestWith;
use PHPUnit\Framework\TestCase;

final class MySQLDialectTest extends TestCase
{
    /**
     * @return Generator<string, array{string, BulkData, null|MySQLInsertOptions, string}>
     */
    public static function provide_insert_statements(): Generator
    {
        yield 'plain, reserved word' => [
            'orders',
            new BulkData([['id' => 1, 'order' => 'a']], ['id' => Types::INTEGER, 'order' => Types::STRING]),
            null,
            'INSERT INTO `orders` (`id`,`order`) VALUES (?,?)',
        ];
        yield 'plain, dotted name' => [
            'orders',
            new BulkData([['id' => 1, 'a.b' => 'a']], ['id' => Types::INTEGER, 'a.b' => Types::STRING]),
            null,
            'INSERT INTO `orders` (`id`,`a.b`) VALUES (?,?)',
        ];
        yield 'skip conflicts, reserved word' => [
            'orders',
            new BulkData([['id' => 1, 'order' => 'a']], ['id' => Types::INTEGER, 'order' => Types::STRING]),
            new MySQLInsertOptions(skipConflicts: true),
            'INSERT INTO `orders` (`id`,`order`) VALUES (?,?) ON DUPLICATE KEY UPDATE id=id',
        ];
        yield 'skip conflicts, dotted name' => [
            'orders',
            new BulkData([['id' => 1, 'a.b' => 'a']], ['id' => Types::INTEGER, 'a.b' => Types::STRING]),
            new MySQLInsertOptions(skipConflicts: true),
            'INSERT INTO `orders` (`id`,`a.b`) VALUES (?,?) ON DUPLICATE KEY UPDATE id=id',
        ];
        yield 'upsert, reserved word' => [
            'orders',
            new BulkData([['id' => 1, 'order' => 'a']], ['id' => Types::INTEGER, 'order' => Types::STRING]),
            new MySQLInsertOptions(upsert: true),
            'INSERT INTO `orders` (`id`,`order`)
                VALUES (?,?)
                ON DUPLICATE KEY UPDATE `id` = VALUES(`id`),`order` = VALUES(`order`)',
        ];
        yield 'upsert, dotted name' => [
            'orders',
            new BulkData([['id' => 1, 'a.b' => 'a']], ['id' => Types::INTEGER, 'a.b' => Types::STRING]),
            new MySQLInsertOptions(upsert: true),
            'INSERT INTO `orders` (`id`,`a.b`)
                VALUES (?,?)
                ON DUPLICATE KEY UPDATE `id` = VALUES(`id`),`a.b` = VALUES(`a.b`)',
        ];
        yield 'upsert with update columns preserving existing values, reserved word' => [
            'orders',
            new BulkData([['id' => 1, 'order' => 'a']], ['id' => Types::INTEGER, 'order' => Types::STRING]),
            new MySQLInsertOptions(upsert: true, updateColumns: ['order'], preserveExistingValues: true),
            'INSERT INTO `orders` (`id`,`order`)
                VALUES (?,?)
                ON DUPLICATE KEY UPDATE `order` = COALESCE(VALUES(`order`), `orders`.`order`)',
        ];
        yield 'upsert with update columns preserving existing values, dotted name' => [
            'orders',
            new BulkData([['id' => 1, 'a.b' => 'a']], ['id' => Types::INTEGER, 'a.b' => Types::STRING]),
            new MySQLInsertOptions(upsert: true, updateColumns: ['a.b'], preserveExistingValues: true),
            'INSERT INTO `orders` (`id`,`a.b`)
                VALUES (?,?)
                ON DUPLICATE KEY UPDATE `a.b` = COALESCE(VALUES(`a.b`), `orders`.`a.b`)',
        ];
    }

    /**
     * @return Generator<string, array{string, BulkData, null|MySQLUpdateOptions, string}>
     */
    public static function provide_update_statements(): Generator
    {
        yield 'replace, reserved word' => [
            'orders',
            new BulkData([['id' => 1, 'order' => 'a']], ['id' => Types::INTEGER, 'order' => Types::STRING]),
            null,
            'REPLACE INTO `orders` (`id`,`order`) VALUES (?,?)',
        ];
        yield 'replace, dotted name' => [
            'orders',
            new BulkData([['id' => 1, 'a.b' => 'a']], ['id' => Types::INTEGER, 'a.b' => Types::STRING]),
            null,
            'REPLACE INTO `orders` (`id`,`a.b`) VALUES (?,?)',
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
            'DELETE FROM `orders` WHERE (`id`, `order`) IN ((?,?))',
        ];
        yield 'dotted name' => [
            'orders',
            new BulkData([['id' => 1, 'a.b' => 'a']], ['id' => Types::INTEGER, 'a.b' => Types::STRING]),
            'DELETE FROM `orders` WHERE (`id`, `a.b`) IN ((?,?))',
        ];
    }

    #[DataProvider('provide_delete_statements')]
    public function test_prepare_delete(string $table, BulkData $rows, string $sql): void
    {
        $connection = DriverManager::getConnection(['driver' => 'pdo_mysql', 'serverVersion' => '8.4.0']);

        static::assertSame($sql, new MySQLDialect($connection->getDatabasePlatform())->prepareDelete(
            new TableDefinition($table, $connection),
            $rows,
        ));
    }

    #[DataProvider('provide_insert_statements')]
    public function test_prepare_insert(string $table, BulkData $rows, ?MySQLInsertOptions $options, string $sql): void
    {
        $connection = DriverManager::getConnection(['driver' => 'pdo_mysql', 'serverVersion' => '8.4.0']);

        static::assertSame($sql, new MySQLDialect($connection->getDatabasePlatform())->prepareInsert(
            new TableDefinition($table, $connection),
            $rows,
            $options,
        ));
    }

    #[DataProvider('provide_update_statements')]
    public function test_prepare_update(string $table, BulkData $rows, ?MySQLUpdateOptions $options, string $sql): void
    {
        $connection = DriverManager::getConnection(['driver' => 'pdo_mysql', 'serverVersion' => '8.4.0']);

        static::assertSame($sql, new MySQLDialect($connection->getDatabasePlatform())->prepareUpdate(
            new TableDefinition($table, $connection),
            $rows,
            $options,
        ));
    }

    #[TestWith(['orders', '`orders`'])]
    #[TestWith(['Orders', '`Orders`'])]
    #[TestWith(['order', '`order`'])]
    #[TestWith(['"my.table"', '`my.table`'])]
    public function test_quoted_table_name_is_the_exact_name(string $table, string $quotedName): void
    {
        static::assertSame(
            $quotedName,
            new TableDefinition($table, DriverManager::getConnection([
                'driver' => 'pdo_mysql',
                'serverVersion' => '8.4.0',
            ]))->quotedName(),
        );
    }

    public function test_schema_qualified_table_name_is_refused(): void
    {
        $this->expectException(RuntimeException::class);
        $this->expectExceptionMessageIsOrContains(
            'Table "flow.orders" has the schema qualifier "flow", but this database platform does not support schemas. Pass the table name without "flow.".',
        );

        new TableDefinition('flow.orders', DriverManager::getConnection([
            'driver' => 'pdo_mysql',
            'serverVersion' => '8.4.0',
        ]))->quotedName();
    }

    public function test_max_bind_parameters(): void
    {
        static::assertSame(65_535, new MySQLDialect(new MySQLPlatform())->maxBindParameters());
    }
}
