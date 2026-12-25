<?php

declare(strict_types=1);

namespace Flow\ClickHouse\Tests\Unit\Schema;

use Flow\ClickHouse\Exception\SchemaException;
use Flow\ClickHouse\Schema\Database;
use Flow\ClickHouse\Tests\Mother\TableMother;
use InvalidArgumentException;
use PHPUnit\Framework\TestCase;

use function Flow\ClickHouse\DSL\clickhouse_column;
use function Flow\ClickHouse\DSL\clickhouse_database;
use function Flow\ClickHouse\DSL\clickhouse_materialized_view;
use function Flow\ClickHouse\DSL\clickhouse_table;
use function Flow\ClickHouse\DSL\clickhouse_view;

final class DatabaseTest extends TestCase
{
    public function test_objects_get_the_name_of_the_database(): void
    {
        $database = clickhouse_database(
            'shop',
            [TableMother::small()],
            [clickhouse_view('v', 'SELECT 1')],
            [clickhouse_materialized_view('mv', 'orders', 'SELECT 1')],
        );

        static::assertSame('shop', $database->table('orders')->database);
        static::assertSame('shop', $database->views[0]->database);
        static::assertSame('shop', $database->materializedViews[0]->database);
        static::assertSame(
            'CREATE TABLE `shop`.`orders` (`id` UInt64) ENGINE = MergeTree ORDER BY tuple()',
            $database->table('orders')->toSql(),
        );
    }

    public function test_sql(): void
    {
        $database = clickhouse_database('my.db`x', [TableMother::small()]);

        static::assertSame('CREATE DATABASE `my.db\\`x`', $database->toSql());
        static::assertSame('CREATE DATABASE IF NOT EXISTS `my.db\\`x`', $database->toSqlIfNotExists());
        static::assertSame('DROP DATABASE `my.db\\`x`', $database->toDropSql());
        static::assertSame('DROP DATABASE IF EXISTS `my.db\\`x`', $database->toDropSqlIfExists());
    }

    public function test_tables(): void
    {
        $database = clickhouse_database('shop', [TableMother::small(), TableMother::full('events')]);

        static::assertSame(['orders', 'events'], $database->tableNames());
        static::assertTrue($database->hasTable('events'));
        static::assertFalse($database->hasTable('Events'));
        static::assertEquals(TableMother::full('events'), $database->table('events'));
    }

    public function test_a_table_that_the_database_does_not_have(): void
    {
        $this->expectException(SchemaException::class);
        $this->expectExceptionMessageIs('Database "shop" has no table "events" in the catalog. Its tables: orders.');

        clickhouse_database('shop', [TableMother::small()])->table('events');
    }

    public function test_a_table_of_another_database(): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessageIs(
            '"orders" names the database "stats", but it is in the list of the database "shop". Remove the database from "orders", or move it to the other list.',
        );

        clickhouse_database('shop', [TableMother::full('orders', 'stats')]);
    }

    public function test_two_tables_of_one_name(): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessageIs(
            'Database "shop" has two objects named "orders". Tables and views share their names in ClickHouse. Rename one of them.',
        );

        clickhouse_database('shop', [TableMother::small(), TableMother::small()]);
    }

    public function test_a_table_and_a_view_of_one_name(): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessageIs(
            'Database "shop" has two objects named "orders". Tables and views share their names in ClickHouse. Rename one of them.',
        );

        clickhouse_database('shop', [TableMother::small()], [clickhouse_view('orders', 'SELECT 1')]);
    }

    public function test_an_empty_name(): void
    {
        $this->expectException(InvalidArgumentException::class);

        clickhouse_database('');
    }

    public function test_merge_adds_objects_and_the_other_database_wins(): void
    {
        $merged = clickhouse_database(
            'shop',
            [TableMother::small(), clickhouse_table('events', [clickhouse_column('id', 'UInt64')])],
            [clickhouse_view('v', 'SELECT 1')],
            [clickhouse_materialized_view('mv', 'orders', 'SELECT 1')],
        )->merge(clickhouse_database(
            'shop',
            [clickhouse_table('orders', [clickhouse_column('name', 'String')])],
            [clickhouse_view('v', 'SELECT 2'), clickhouse_view('w', 'SELECT 3')],
            [clickhouse_materialized_view('mv', 'orders', 'SELECT 4')],
        ));

        static::assertSame(['orders', 'events'], $merged->tableNames());
        static::assertSame(['name'], $merged->table('orders')->columnNames());
        static::assertEquals(
            [clickhouse_view('v', 'SELECT 2', 'shop'), clickhouse_view('w', 'SELECT 3', 'shop')],
            $merged->views,
        );
        static::assertEquals(
            [clickhouse_materialized_view('mv', 'orders', 'SELECT 4', 'shop')],
            $merged->materializedViews,
        );
    }

    public function test_normalize(): void
    {
        $database = clickhouse_database(
            'shop',
            [TableMother::full()],
            [clickhouse_view('v', 'SELECT 1')],
            [clickhouse_materialized_view('mv', 'orders', 'SELECT 1')],
        );

        static::assertSame(
            [
                'name' => 'shop',
                'tables' => [TableMother::full()->normalize()],
                'views' => [clickhouse_view('v', 'SELECT 1', 'shop')->normalize()],
                'materialized_views' => [clickhouse_materialized_view('mv', 'orders', 'SELECT 1', 'shop')->normalize()],
            ],
            $database->normalize(),
        );
        static::assertEquals($database, Database::fromArray($database->normalize()));
        static::assertEquals(clickhouse_database('shop'), Database::fromArray(['name' => 'shop']));
    }
}
