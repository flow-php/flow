<?php

declare(strict_types=1);

namespace Flow\ClickHouse\Tests\Unit\Schema;

use Flow\ClickHouse\Schema\MaterializedView;
use InvalidArgumentException;
use PHPUnit\Framework\Attributes\TestWith;
use PHPUnit\Framework\TestCase;

use function Flow\ClickHouse\DSL\clickhouse_materialized_view;

final class MaterializedViewTest extends TestCase
{
    #[TestWith(['mv', 'daily', null, 'CREATE MATERIALIZED VIEW `mv` TO `daily` AS SELECT id FROM orders'])]
    #[TestWith([
        'mv',
        'daily',
        'shop',
        'CREATE MATERIALIZED VIEW `shop`.`mv` TO `shop`.`daily` AS SELECT id FROM orders',
    ])]
    #[TestWith([
        'mv',
        'stats.daily',
        'shop',
        'CREATE MATERIALIZED VIEW `shop`.`mv` TO `stats`.`daily` AS SELECT id FROM orders',
    ])]
    #[TestWith([
        'mv TO `x',
        'my target',
        'my db',
        'CREATE MATERIALIZED VIEW `my db`.`mv TO \\`x` TO `my db`.`my target` AS SELECT id FROM orders',
    ])]
    public function test_sql(string $name, string $target, ?string $database, string $sql): void
    {
        static::assertSame(
            $sql,
            clickhouse_materialized_view($name, $target, 'SELECT id FROM orders', $database)->toSql(),
        );
    }

    #[TestWith(['mv', null, '`mv`'])]
    #[TestWith(['a.b`c', 'my db', '`my db`.`a.b\\`c`'])]
    public function test_drop_sql(string $name, ?string $database, string $identifier): void
    {
        $view = clickhouse_materialized_view($name, 'daily', 'SELECT 1', $database);

        static::assertSame('DROP VIEW ' . $identifier, $view->toDropSql());
        static::assertSame('DROP VIEW IF EXISTS ' . $identifier, $view->toDropSqlIfExists());
    }

    public function test_normalize(): void
    {
        $view = clickhouse_materialized_view('mv', 'daily', 'SELECT 1', 'shop');

        static::assertSame(
            ['name' => 'mv', 'target_table' => 'daily', 'definition' => 'SELECT 1', 'database' => 'shop'],
            $view->normalize(),
        );
        static::assertEquals($view, MaterializedView::fromArray($view->normalize()));
        static::assertEquals(
            clickhouse_materialized_view('mv', 'daily', 'SELECT 1'),
            MaterializedView::fromArray(['name' => 'mv', 'target_table' => 'daily', 'definition' => 'SELECT 1']),
        );
    }

    #[TestWith(['', 'daily', null])]
    #[TestWith(['mv', '', null])]
    #[TestWith(['mv', 'a.b.c', null])]
    #[TestWith(['mv', 'daily', ''])]
    public function test_a_name_that_clickhouse_cannot_have(string $name, string $target, ?string $database): void
    {
        $this->expectException(InvalidArgumentException::class);

        clickhouse_materialized_view($name, $target, 'SELECT 1', $database);
    }
}
