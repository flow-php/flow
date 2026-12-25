<?php

declare(strict_types=1);

namespace Flow\ClickHouse\Tests\Unit\Schema;

use Flow\ClickHouse\Schema\Column;
use Flow\ClickHouse\Schema\DefaultKind;
use Generator;
use InvalidArgumentException;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\Attributes\TestWith;
use PHPUnit\Framework\TestCase;

use function Flow\ClickHouse\DSL\clickhouse_column;

final class ColumnTest extends TestCase
{
    /**
     * @return Generator<string, array{Column, string}>
     */
    public static function columns(): Generator
    {
        yield 'name and type' => [clickhouse_column('id', 'UInt64'), '`id` UInt64'];
        yield 'type with arguments' => [
            clickhouse_column('name', 'LowCardinality(Nullable(String))'),
            '`name` LowCardinality(Nullable(String))',
        ];
        yield 'name with a backtick, a dot and a backslash' => [
            clickhouse_column('a`b.c\\d', 'String'),
            '`a\\`b.c\\\\d` String',
        ];
        yield 'DEFAULT' => [
            clickhouse_column('day', 'Date', DefaultKind::DEFAULT, 'toDate(created)'),
            '`day` Date DEFAULT toDate(created)',
        ];
        yield 'MATERIALIZED' => [
            clickhouse_column('day', 'Date', DefaultKind::MATERIALIZED, 'toDate(created)'),
            '`day` Date MATERIALIZED toDate(created)',
        ];
        yield 'ALIAS' => [
            clickhouse_column('next_id', 'UInt64', DefaultKind::ALIAS, 'id + 1'),
            '`next_id` UInt64 ALIAS id + 1',
        ];
        yield 'EPHEMERAL' => [clickhouse_column('raw', 'String', DefaultKind::EPHEMERAL), '`raw` String EPHEMERAL'];
        yield 'EPHEMERAL with an expression' => [
            clickhouse_column('raw', 'UInt64', DefaultKind::EPHEMERAL, 'id + 1'),
            '`raw` UInt64 EPHEMERAL id + 1',
        ];
        yield 'default expression that is falsy in PHP' => [
            clickhouse_column('price', 'Decimal(18, 2)', DefaultKind::DEFAULT, '0'),
            '`price` Decimal(18, 2) DEFAULT 0',
        ];
        yield 'comment' => [clickhouse_column('id', 'UInt64', comment: 'the key'), "`id` UInt64 COMMENT 'the key'"];
        yield 'comment with characters that need an escape' => [
            clickhouse_column('id', 'UInt64', comment: "it's a\\b\n\t\r\0\x08\x0C é"),
            "`id` UInt64 COMMENT 'it\\'s a\\\\b\\n\\t\\r\\0\\b\\f é'",
        ];
        yield 'codec' => [clickhouse_column('id', 'UInt64', codec: 'Delta, ZSTD'), '`id` UInt64 CODEC(Delta, ZSTD)'];
        yield 'ttl' => [
            clickhouse_column('note', 'String', ttl: 'day + toIntervalDay(1)'),
            '`note` String TTL day + toIntervalDay(1)',
        ];
        yield 'all arguments' => [
            clickhouse_column('n', 'UInt64', DefaultKind::DEFAULT, 'id', 'a number', 'ZSTD(1)', 'day'),
            "`n` UInt64 DEFAULT id COMMENT 'a number' CODEC(ZSTD(1)) TTL day",
        ];
    }

    #[DataProvider('columns')]
    public function test_sql(Column $column, string $sql): void
    {
        static::assertSame($sql, $column->toSql());
    }

    #[DataProvider('columns')]
    public function test_array_and_back(Column $column, string $sql): void
    {
        static::assertEquals($column, Column::fromArray($column->normalize()));
    }

    public function test_normalize(): void
    {
        static::assertSame(
            [
                'name' => 'n',
                'type' => 'UInt64',
                'default_kind' => 'DEFAULT',
                'default_expression' => 'id',
                'comment' => 'a number',
                'codec' => 'ZSTD(1)',
                'ttl' => 'day',
                'position' => 3,
            ],
            new Column('n', 'UInt64', DefaultKind::DEFAULT, 'id', 'a number', 'ZSTD(1)', 'day', 3)->normalize(),
        );
    }

    public function test_from_array_with_the_name_and_the_type(): void
    {
        static::assertEquals(
            clickhouse_column('id', 'UInt64'),
            Column::fromArray(['name' => 'id', 'type' => 'UInt64']),
        );
    }

    public function test_position_survives_the_array_and_is_no_part_of_equality(): void
    {
        $column = new Column('id', 'UInt64', position: 3);

        static::assertSame(3, Column::fromArray($column->normalize())->position);
        static::assertTrue($column->isEqual(clickhouse_column('id', 'UInt64')));
    }

    /**
     * @return Generator<string, array{Column}>
     */
    public static function differentColumns(): Generator
    {
        yield 'name' => [clickhouse_column('m', 'UInt64', DefaultKind::DEFAULT, 'id', 'c', 'ZSTD', 'day')];
        yield 'type' => [clickhouse_column('n', 'UInt32', DefaultKind::DEFAULT, 'id', 'c', 'ZSTD', 'day')];
        yield 'kind' => [clickhouse_column('n', 'UInt64', DefaultKind::ALIAS, 'id', 'c', 'ZSTD', 'day')];
        yield 'expression' => [clickhouse_column('n', 'UInt64', DefaultKind::DEFAULT, '1', 'c', 'ZSTD', 'day')];
        yield 'comment' => [clickhouse_column('n', 'UInt64', DefaultKind::DEFAULT, 'id', 'd', 'ZSTD', 'day')];
        yield 'codec' => [clickhouse_column('n', 'UInt64', DefaultKind::DEFAULT, 'id', 'c', 'LZ4', 'day')];
        yield 'ttl' => [clickhouse_column('n', 'UInt64', DefaultKind::DEFAULT, 'id', 'c', 'ZSTD')];
    }

    #[DataProvider('differentColumns')]
    public function test_columns_that_are_not_equal(Column $other): void
    {
        static::assertFalse(clickhouse_column('n', 'UInt64', DefaultKind::DEFAULT, 'id', 'c', 'ZSTD', 'day')->isEqual(
            $other,
        ));
    }

    #[TestWith([''])]
    #[TestWith(["a\0b"])]
    public function test_a_name_that_clickhouse_cannot_have(string $name): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessageIs(
            'Name "' . $name . '" cannot be used in ClickHouse. A name needs at least one character and no NUL.',
        );

        clickhouse_column($name, 'UInt64');
    }

    public function test_an_empty_comment_is_no_comment(): void
    {
        static::assertTrue(clickhouse_column('id', 'UInt64', comment: '')->isEqual(clickhouse_column('id', 'UInt64')));
    }

    public function test_with_default_changes_only_the_default(): void
    {
        $column = new Column('day', 'Date', DefaultKind::DEFAULT, 'today()', 'the day', 'ZSTD', 'day + 1', 3);

        static::assertEquals(
            new Column('day', 'Date', DefaultKind::MATERIALIZED, 'toDate(ts)', 'the day', 'ZSTD', 'day + 1', 3),
            $column->withDefault(DefaultKind::MATERIALIZED, 'toDate(ts)'),
        );
        static::assertEquals(
            new Column('day', 'Date', null, null, 'the day', 'ZSTD', 'day + 1', 3),
            $column->withDefault(null, null),
        );
    }

    public function test_an_expression_without_a_kind(): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessageIs(
            'Column "day" has the default expression "toDate(created)" without a kind. Pass a DefaultKind, for example DefaultKind::DEFAULT.',
        );

        clickhouse_column('day', 'Date', defaultExpression: 'toDate(created)');
    }

    #[TestWith([DefaultKind::ALIAS, null])]
    #[TestWith([DefaultKind::DEFAULT, null])]
    #[TestWith([DefaultKind::MATERIALIZED, null])]
    #[TestWith([DefaultKind::DEFAULT, ''])]
    public function test_a_kind_without_an_expression(DefaultKind $kind, ?string $expression): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessageIs(
            'Column "day" is ' . $kind->value . ' and has no expression. Only EPHEMERAL works without one.',
        );

        clickhouse_column('day', 'Date', $kind, $expression);
    }
}
