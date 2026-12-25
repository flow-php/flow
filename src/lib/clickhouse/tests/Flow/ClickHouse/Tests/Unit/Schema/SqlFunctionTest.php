<?php

declare(strict_types=1);

namespace Flow\ClickHouse\Tests\Unit\Schema;

use Flow\ClickHouse\Schema\SqlFunction;
use InvalidArgumentException;
use PHPUnit\Framework\Attributes\TestWith;
use PHPUnit\Framework\TestCase;

use function Flow\ClickHouse\DSL\clickhouse_sql_function;

final class SqlFunctionTest extends TestCase
{
    #[TestWith(['price', 'CREATE FUNCTION `price` AS (x, k) -> x * k'])]
    #[TestWith(['a.b`c', 'CREATE FUNCTION `a.b\\`c` AS (x, k) -> x * k'])]
    public function test_sql(string $name, string $sql): void
    {
        static::assertSame($sql, clickhouse_sql_function($name, '(x, k) -> x * k')->toSql());
    }

    public function test_sql_or_replace(): void
    {
        static::assertSame(
            'CREATE OR REPLACE FUNCTION `price` AS x -> x * 2',
            clickhouse_sql_function('price', 'x -> x * 2')->toSqlOrReplace(),
        );
    }

    public function test_drop_sql(): void
    {
        $function = clickhouse_sql_function('a.b`c', 'x -> x');

        static::assertSame('DROP FUNCTION `a.b\\`c`', $function->toDropSql());
        static::assertSame('DROP FUNCTION IF EXISTS `a.b\\`c`', $function->toDropSqlIfExists());
    }

    public function test_normalize(): void
    {
        $function = clickhouse_sql_function('price', 'x -> x * 2');

        static::assertSame(['name' => 'price', 'expression' => 'x -> x * 2'], $function->normalize());
        static::assertEquals($function, SqlFunction::fromArray($function->normalize()));
    }

    public function test_an_empty_name(): void
    {
        $this->expectException(InvalidArgumentException::class);

        clickhouse_sql_function('', 'x -> x');
    }
}
