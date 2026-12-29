<?php

declare(strict_types=1);

namespace Flow\PostgreSql\Tests\Integration\Client\Infrastructure\PgSql;

use Flow\PostgreSql\Client\Infrastructure\PgSql\ConvertingColumns;
use Flow\PostgreSql\Client\Types\ValueConverters;
use Flow\PostgreSql\QueryBuilder\Sql;
use Flow\PostgreSql\Tests\Integration\PostgreSqlTestCase;
use PHPUnit\Framework\Attributes\DataProvider;

use function Flow\PostgreSql\DSL\cast;
use function Flow\PostgreSql\DSL\column_type_integer;
use function Flow\PostgreSql\DSL\column_type_text;
use function Flow\PostgreSql\DSL\literal;
use function Flow\PostgreSql\DSL\select;
use function pg_fetch_assoc;

final class ConvertingColumnsTest extends PostgreSqlTestCase
{
    /**
     * @return iterable<string, array{Sql, int|string}>
     */
    public static function duplicate_names(): iterable
    {
        yield 'int4 last' => [
            select(cast(literal('x'), column_type_text())->as('a'), cast(literal(1), column_type_integer())->as('a')),
            1,
        ];

        yield 'text last' => [
            select(cast(literal(1), column_type_integer())->as('a'), cast(literal('x'), column_type_text())->as('a')),
            'x',
        ];
    }

    #[DataProvider('duplicate_names')]
    public function test_by_oid_keeps_last_duplicate_name(Sql $query, int|string $expected): void
    {
        $result = $this->pgsqlContext()->result($query);

        static::assertSame(
            ['a' => $expected],
            ConvertingColumns::byOid($result, [23 => 'int4', 25 => 'text'], ValueConverters::create())->convert(
                pg_fetch_assoc($result) ?: [],
            ),
        );
    }

    #[DataProvider('duplicate_names')]
    public function test_of_keeps_last_duplicate_name(Sql $query, int|string $expected): void
    {
        $result = $this->pgsqlContext()->result($query);

        static::assertSame(
            ['a' => $expected],
            ConvertingColumns::of($result, ValueConverters::create())->convert(pg_fetch_assoc($result) ?: []),
        );
    }
}
