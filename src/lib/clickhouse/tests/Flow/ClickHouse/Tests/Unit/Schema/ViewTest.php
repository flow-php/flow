<?php

declare(strict_types=1);

namespace Flow\ClickHouse\Tests\Unit\Schema;

use Flow\ClickHouse\Schema\View;
use InvalidArgumentException;
use PHPUnit\Framework\Attributes\TestWith;
use PHPUnit\Framework\TestCase;

use function Flow\ClickHouse\DSL\clickhouse_view;

final class ViewTest extends TestCase
{
    #[TestWith(['v', null, 'CREATE VIEW `v` AS SELECT 1 AS x'])]
    #[TestWith(['v', 'shop', 'CREATE VIEW `shop`.`v` AS SELECT 1 AS x'])]
    #[TestWith(['a.b`c', 'my db', 'CREATE VIEW `my db`.`a.b\\`c` AS SELECT 1 AS x'])]
    public function test_sql(string $name, ?string $database, string $sql): void
    {
        static::assertSame($sql, clickhouse_view($name, 'SELECT 1 AS x', $database)->toSql());
    }

    public function test_sql_or_replace(): void
    {
        static::assertSame(
            'CREATE OR REPLACE VIEW `shop`.`v` AS SELECT 1 AS x',
            clickhouse_view('v', 'SELECT 1 AS x', 'shop')->toSqlOrReplace(),
        );
    }

    #[TestWith(['v', null, '`v`'])]
    #[TestWith(['a.b`c', 'my db', '`my db`.`a.b\\`c`'])]
    public function test_drop_sql(string $name, ?string $database, string $identifier): void
    {
        $view = clickhouse_view($name, 'SELECT 1', $database);

        static::assertSame('DROP VIEW ' . $identifier, $view->toDropSql());
        static::assertSame('DROP VIEW IF EXISTS ' . $identifier, $view->toDropSqlIfExists());
    }

    public function test_normalize(): void
    {
        $view = clickhouse_view('v', 'SELECT 1', 'shop');

        static::assertSame(['name' => 'v', 'definition' => 'SELECT 1', 'database' => 'shop'], $view->normalize());
        static::assertEquals($view, View::fromArray($view->normalize()));
        static::assertEquals(
            clickhouse_view('v', 'SELECT 1'),
            View::fromArray(['name' => 'v', 'definition' => 'SELECT 1']),
        );
    }

    #[TestWith(['', null])]
    #[TestWith(['v', ''])]
    public function test_an_empty_name(string $name, ?string $database): void
    {
        $this->expectException(InvalidArgumentException::class);

        clickhouse_view($name, 'SELECT 1', $database);
    }
}
