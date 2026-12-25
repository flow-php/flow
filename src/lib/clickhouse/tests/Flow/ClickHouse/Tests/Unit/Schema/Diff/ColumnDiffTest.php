<?php

declare(strict_types=1);

namespace Flow\ClickHouse\Tests\Unit\Schema\Diff;

use Flow\ClickHouse\Exception\SchemaException;
use Flow\ClickHouse\Schema\Column;
use Flow\ClickHouse\Schema\DefaultKind;
use Flow\ClickHouse\Schema\Diff\ColumnDiff;
use Generator;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\Attributes\TestWith;
use PHPUnit\Framework\TestCase;

use function Flow\ClickHouse\DSL\clickhouse_column;
use function Flow\ClickHouse\DSL\clickhouse_table;
use function Flow\ClickHouse\DSL\clickhouse_table_options;

final class ColumnDiffTest extends TestCase
{
    private const string MATERIALIZE = 'MATERIALIZE COLUMN `v` SETTINGS mutations_sync = 2';

    private const string ZERO = "MODIFY COLUMN `v` UInt8 DEFAULT defaultValueOfTypeName('UInt8')";

    /**
     * @return Generator<string, array{Column, Column, list<string>}>
     */
    public static function changes(): Generator
    {
        $plain = clickhouse_column('v', 'UInt8');
        $default = clickhouse_column('v', 'UInt8', DefaultKind::DEFAULT, '1');
        $materialized = clickhouse_column('v', 'UInt8', DefaultKind::MATERIALIZED, 'id');
        $alias = clickhouse_column('v', 'UInt8', DefaultKind::ALIAS, 'id');
        $ephemeral = clickhouse_column('v', 'UInt8', DefaultKind::EPHEMERAL);

        yield 'nothing' => [$default, $default, []];
        yield 'default changed' => [
            $default,
            clickhouse_column('v', 'UInt8', DefaultKind::DEFAULT, '2'),
            [self::MATERIALIZE, 'MODIFY COLUMN `v` UInt8 DEFAULT 2'],
        ];
        yield 'default removed' => [$default, $plain, [self::MATERIALIZE, 'MODIFY COLUMN `v` REMOVE DEFAULT']];
        yield 'default added' => [
            $plain,
            $default,
            [self::ZERO, self::MATERIALIZE, 'MODIFY COLUMN `v` UInt8 DEFAULT 1'],
        ];
        yield 'default added to a type with quotes' => [
            clickhouse_column('v', "Enum8('a' = 1)"),
            clickhouse_column('v', "Enum8('a' = 1)", DefaultKind::DEFAULT, "'a'"),
            [
                "MODIFY COLUMN `v` Enum8('a' = 1) DEFAULT defaultValueOfTypeName('Enum8(\\'a\\' = 1)')",
                self::MATERIALIZE,
                "MODIFY COLUMN `v` Enum8('a' = 1) DEFAULT 'a'",
            ],
        ];
        yield 'DEFAULT to MATERIALIZED' => [
            $default,
            $materialized,
            [self::MATERIALIZE, 'MODIFY COLUMN `v` UInt8 MATERIALIZED id'],
        ];
        yield 'MATERIALIZED to DEFAULT' => [
            $materialized,
            $default,
            [self::MATERIALIZE, 'MODIFY COLUMN `v` UInt8 DEFAULT 1'],
        ];
        yield 'MATERIALIZED expression changed' => [
            $materialized,
            clickhouse_column('v', 'UInt8', DefaultKind::MATERIALIZED, 'id + 1'),
            ['MODIFY COLUMN `v` UInt8 MATERIALIZED id + 1', self::MATERIALIZE],
        ];
        yield 'plain to MATERIALIZED' => [
            $plain,
            $materialized,
            [self::ZERO, self::MATERIALIZE, 'MODIFY COLUMN `v` UInt8 MATERIALIZED id'],
        ];
        yield 'MATERIALIZED to plain' => [
            $materialized,
            $plain,
            [self::MATERIALIZE, 'MODIFY COLUMN `v` REMOVE MATERIALIZED'],
        ];
        yield 'ALIAS expression changed' => [
            $alias,
            clickhouse_column('v', 'UInt8', DefaultKind::ALIAS, 'id + 1'),
            ['MODIFY COLUMN `v` UInt8 ALIAS id + 1'],
        ];
        yield 'ALIAS to EPHEMERAL' => [$alias, $ephemeral, ['MODIFY COLUMN `v` UInt8 EPHEMERAL']];
        yield 'EPHEMERAL to ALIAS' => [$ephemeral, $alias, ['MODIFY COLUMN `v` UInt8 ALIAS id']];
        yield 'EPHEMERAL expression added' => [
            $ephemeral,
            clickhouse_column('v', 'UInt8', DefaultKind::EPHEMERAL, '7'),
            ['MODIFY COLUMN `v` UInt8 EPHEMERAL 7'],
        ];
        yield 'EPHEMERAL expression changed' => [
            clickhouse_column('v', 'UInt8', DefaultKind::EPHEMERAL, '7'),
            clickhouse_column('v', 'UInt8', DefaultKind::EPHEMERAL, '8'),
            ['MODIFY COLUMN `v` UInt8 EPHEMERAL 8'],
        ];
        yield 'EPHEMERAL to DEFAULT' => [$ephemeral, $default, ['MODIFY COLUMN `v` UInt8 DEFAULT 1']];
        yield 'EPHEMERAL to MATERIALIZED' => [$ephemeral, $materialized, ['MODIFY COLUMN `v` UInt8 MATERIALIZED id']];
        yield 'type of a DEFAULT column' => [
            $default,
            clickhouse_column('v', 'UInt16', DefaultKind::DEFAULT, '1'),
            [self::MATERIALIZE, 'MODIFY COLUMN `v` UInt16 SETTINGS mutations_sync = 2'],
        ];
        yield 'type of a MATERIALIZED column' => [
            $materialized,
            clickhouse_column('v', 'UInt16', DefaultKind::MATERIALIZED, 'id'),
            [self::MATERIALIZE, 'MODIFY COLUMN `v` UInt16 SETTINGS mutations_sync = 2'],
        ];
        yield 'type of an ALIAS column' => [
            $alias,
            clickhouse_column('v', 'UInt16', DefaultKind::ALIAS, 'id'),
            ['MODIFY COLUMN `v` UInt16 SETTINGS mutations_sync = 2'],
        ];
        yield 'type and default' => [
            $default,
            clickhouse_column('v', 'UInt16', DefaultKind::DEFAULT, '2'),
            [
                self::MATERIALIZE,
                'MODIFY COLUMN `v` UInt16 SETTINGS mutations_sync = 2',
                'MODIFY COLUMN `v` UInt16 DEFAULT 2',
            ],
        ];
        yield 'plain to Nullable' => [
            $plain,
            clickhouse_column('v', 'Nullable(UInt8)'),
            [
                self::ZERO,
                self::MATERIALIZE,
                'MODIFY COLUMN `v` REMOVE DEFAULT',
                'MODIFY COLUMN `v` Nullable(UInt8) SETTINGS mutations_sync = 2',
            ],
        ];
        yield 'plain to Nullable with a default' => [
            $plain,
            clickhouse_column('v', 'Nullable(UInt8)', DefaultKind::DEFAULT, '1'),
            [
                self::ZERO,
                self::MATERIALIZE,
                'MODIFY COLUMN `v` Nullable(UInt8) SETTINGS mutations_sync = 2',
                'MODIFY COLUMN `v` Nullable(UInt8) DEFAULT 1',
            ],
        ];
        yield 'type and comment' => [
            $plain,
            clickhouse_column('v', 'UInt16', comment: "it's"),
            ['MODIFY COLUMN `v` UInt16 SETTINGS mutations_sync = 2', "COMMENT COLUMN `v` 'it\\'s'"],
        ];
        yield 'comment removed' => [clickhouse_column('v', 'UInt8', comment: 'a'), $plain, ["COMMENT COLUMN `v` ''"]];
        yield 'codec added' => [
            $plain,
            clickhouse_column('v', 'UInt8', codec: 'Delta, ZSTD(3)'),
            ['MODIFY COLUMN `v` CODEC(Delta, ZSTD(3))'],
        ];
        yield 'codec changed' => [
            clickhouse_column('v', 'UInt8', codec: 'ZSTD(1)'),
            clickhouse_column('v', 'UInt8', codec: 'ZSTD(3)'),
            ['MODIFY COLUMN `v` CODEC(ZSTD(3))'],
        ];
        yield 'codec removed' => [
            clickhouse_column('v', 'UInt8', codec: 'ZSTD(3)'),
            $plain,
            ['MODIFY COLUMN `v` REMOVE CODEC'],
        ];
        yield 'TTL added' => [
            $plain,
            clickhouse_column('v', 'UInt8', ttl: 'day + toIntervalDay(1)'),
            ['MODIFY COLUMN `v` UInt8 TTL day + toIntervalDay(1)'],
        ];
        yield 'TTL removed' => [
            clickhouse_column('v', 'UInt8', ttl: 'day + toIntervalDay(1)'),
            $plain,
            ['MODIFY COLUMN `v` REMOVE TTL'],
        ];
        yield 'name with a backtick' => [
            clickhouse_column('a`b', 'UInt8'),
            clickhouse_column('a`b', 'UInt8', comment: 'c'),
            ["COMMENT COLUMN `a\\`b` 'c'"],
        ];
    }

    /**
     * @param list<string> $actions
     */
    #[DataProvider('changes')]
    public function test_a_change_of_a_mergetree_column(Column $source, Column $target, array $actions): void
    {
        static::assertSame($actions, ColumnDiff::between(
            'shop',
            clickhouse_table('orders', [$target]),
            $source,
            $target,
        ));
    }

    /**
     * @return Generator<string, array{Column, Column, list<string>}>
     */
    public static function changesOutsideMergeTree(): Generator
    {
        $plain = clickhouse_column('v', 'UInt8');
        $default = clickhouse_column('v', 'UInt8', DefaultKind::DEFAULT, '1');
        $materialized = clickhouse_column('v', 'UInt8', DefaultKind::MATERIALIZED, 'id');

        yield 'default changed' => [
            $default,
            clickhouse_column('v', 'UInt8', DefaultKind::DEFAULT, '2'),
            ['MODIFY COLUMN `v` UInt8 DEFAULT 2'],
        ];
        yield 'default added' => [$plain, $default, ['MODIFY COLUMN `v` UInt8 DEFAULT 1']];
        yield 'default removed' => [$default, $plain, ['MODIFY COLUMN `v` REMOVE DEFAULT']];
        yield 'MATERIALIZED expression changed' => [
            $materialized,
            clickhouse_column('v', 'UInt8', DefaultKind::MATERIALIZED, 'id + 1'),
            ['MODIFY COLUMN `v` UInt8 MATERIALIZED id + 1'],
        ];
        yield 'type of a DEFAULT column' => [
            $default,
            clickhouse_column('v', 'UInt16', DefaultKind::DEFAULT, '1'),
            ['MODIFY COLUMN `v` UInt16 SETTINGS mutations_sync = 2'],
        ];
    }

    /**
     * @param list<string> $actions
     */
    #[DataProvider('changesOutsideMergeTree')]
    public function test_a_change_outside_the_mergetree_family(Column $source, Column $target, array $actions): void
    {
        static::assertSame($actions, ColumnDiff::between(
            'shop',
            clickhouse_table('orders', [$target], clickhouse_table_options(engine: 'Memory')),
            $source,
            $target,
        ));
    }

    /**
     * @return Generator<string, array{Column, Column, list<string>}>
     */
    public static function changesOfAReplicatedTable(): Generator
    {
        $plain = clickhouse_column('v', 'UInt8');
        $default = clickhouse_column('v', 'UInt8', DefaultKind::DEFAULT, '1');
        $materialized = clickhouse_column('v', 'UInt8', DefaultKind::MATERIALIZED, 'id');

        yield 'comment changed' => [
            $default,
            clickhouse_column('v', 'UInt8', DefaultKind::DEFAULT, '1', "it's"),
            ["MODIFY COLUMN `v` UInt8 COMMENT 'it\\'s' SETTINGS alter_sync = 2"],
        ];
        yield 'comment removed' => [
            clickhouse_column('v', 'UInt8', comment: 'a'),
            $plain,
            ["MODIFY COLUMN `v` UInt8 COMMENT '' SETTINGS alter_sync = 2"],
        ];
        yield 'type and comment' => [
            $plain,
            clickhouse_column('v', 'UInt16', comment: 'c'),
            [
                'MODIFY COLUMN `v` UInt16 SETTINGS mutations_sync = 2, alter_sync = 2',
                "MODIFY COLUMN `v` UInt16 COMMENT 'c' SETTINGS alter_sync = 2",
            ],
        ];
        yield 'default changed' => [
            $default,
            clickhouse_column('v', 'UInt8', DefaultKind::DEFAULT, '2'),
            [self::MATERIALIZE . ', alter_sync = 2', 'MODIFY COLUMN `v` UInt8 DEFAULT 2 SETTINGS alter_sync = 2'],
        ];
        yield 'default removed' => [
            $default,
            $plain,
            [self::MATERIALIZE . ', alter_sync = 2', 'MODIFY COLUMN `v` REMOVE DEFAULT SETTINGS alter_sync = 2'],
        ];
        yield 'default added' => [
            $plain,
            $default,
            [
                self::ZERO . ' SETTINGS alter_sync = 2',
                self::MATERIALIZE . ', alter_sync = 2',
                'MODIFY COLUMN `v` UInt8 DEFAULT 1 SETTINGS alter_sync = 2',
            ],
        ];
        yield 'DEFAULT to MATERIALIZED' => [
            $default,
            $materialized,
            [self::MATERIALIZE . ', alter_sync = 2', 'MODIFY COLUMN `v` UInt8 MATERIALIZED id SETTINGS alter_sync = 2'],
        ];
        yield 'MATERIALIZED to DEFAULT' => [
            $materialized,
            $default,
            [self::MATERIALIZE . ', alter_sync = 2', 'MODIFY COLUMN `v` UInt8 DEFAULT 1 SETTINGS alter_sync = 2'],
        ];
        yield 'MATERIALIZED expression changed' => [
            $materialized,
            clickhouse_column('v', 'UInt8', DefaultKind::MATERIALIZED, 'id + 1'),
            [
                'MODIFY COLUMN `v` UInt8 MATERIALIZED id + 1 SETTINGS alter_sync = 2',
                self::MATERIALIZE . ', alter_sync = 2',
            ],
        ];
        yield 'ALIAS expression changed' => [
            clickhouse_column('v', 'UInt8', DefaultKind::ALIAS, 'id'),
            clickhouse_column('v', 'UInt8', DefaultKind::ALIAS, 'id + 1'),
            ['MODIFY COLUMN `v` UInt8 ALIAS id + 1 SETTINGS alter_sync = 2'],
        ];
        yield 'EPHEMERAL expression changed' => [
            clickhouse_column('v', 'UInt8', DefaultKind::EPHEMERAL, '7'),
            clickhouse_column('v', 'UInt8', DefaultKind::EPHEMERAL, '8'),
            ['MODIFY COLUMN `v` UInt8 EPHEMERAL 8 SETTINGS alter_sync = 2'],
        ];
        yield 'codec and TTL' => [
            $plain,
            clickhouse_column('v', 'UInt8', codec: 'ZSTD(3)', ttl: 'day'),
            [
                'MODIFY COLUMN `v` CODEC(ZSTD(3)) SETTINGS alter_sync = 2',
                'MODIFY COLUMN `v` UInt8 TTL day SETTINGS alter_sync = 2',
            ],
        ];
    }

    /**
     * @param list<string> $actions
     */
    #[DataProvider('changesOfAReplicatedTable')]
    public function test_a_change_of_a_replicated_table(Column $source, Column $target, array $actions): void
    {
        static::assertSame($actions, ColumnDiff::between(
            'shop',
            clickhouse_table('orders', [$target], clickhouse_table_options(engine: "ReplicatedMergeTree('/p', 'r')")),
            $source,
            $target,
        ));
    }

    #[TestWith(['Int8', 'Int16'])]
    #[TestWith(['Int64', 'Int256'])]
    #[TestWith(['UInt8', 'UInt16'])]
    #[TestWith(['UInt128', 'UInt256'])]
    #[TestWith(['UInt8', 'Int16'])]
    #[TestWith(['UInt64', 'Int128'])]
    #[TestWith(['Float32', 'Float64'])]
    #[TestWith(['Decimal(9, 2)', 'Decimal(18, 2)'])]
    #[TestWith(['Decimal(10, 2)', 'Decimal(12, 4)'])]
    #[TestWith(['Decimal(18, 2)', 'Decimal(38, 4)'])]
    #[TestWith(['Array(Int32)', 'Array(Int64)'])]
    #[TestWith(['Map(String, Int32)', 'Map(String, Int64)'])]
    #[TestWith(['Tuple(a Int32, b String)', 'Tuple(a Int64, b String)'])]
    #[TestWith(['Tuple(`a b` Decimal(9, 2))', 'Tuple(`a b` Decimal(18, 2))'])]
    #[TestWith(['Tuple(Int32, Decimal(9, 2))', 'Tuple(Int64, Decimal(9, 2))'])]
    #[TestWith(["Tuple(a  Int32,\n b\tString)", 'Tuple(a Int64, b String)'])]
    #[TestWith(['Tuple(`a` Int32)', 'Tuple(a Int64)'])]
    #[TestWith(['Nullable(Int32)', 'Nullable(Int64)'])]
    #[TestWith(['Map(String, Array(UInt8))', 'Map(String, Array(Int16))'])]
    public function test_a_type_that_holds_every_old_value_and_its_way_back(string $source, string $target): void
    {
        $from = clickhouse_column('v', $source);
        $to = clickhouse_column('v', $target);
        $table = clickhouse_table('orders', [$to]);

        static::assertSame(
            ['MODIFY COLUMN `v` ' . $target . ' SETTINGS mutations_sync = 2'],
            ColumnDiff::between('shop', $table, $from, $to),
        );

        $this->expectException(SchemaException::class);
        $this->expectExceptionMessageIsOrContains(
            'Column "shop.orders.v" cannot change from ' . $target . ' to ' . $source . ': ',
        );

        ColumnDiff::between('shop', $table, $to, $from);
    }

    #[TestWith(['String', 'LowCardinality(String)'])]
    #[TestWith(['LowCardinality(String)', 'String'])]
    #[TestWith(['Nullable(String)', 'LowCardinality(Nullable(String))'])]
    #[TestWith(['LowCardinality(Nullable(String))', 'Nullable(String)'])]
    #[TestWith(['Array(String)', 'Array(LowCardinality(String))'])]
    #[TestWith(['Array(LowCardinality(String))', 'Array(String)'])]
    public function test_a_low_cardinality_type_in_both_directions(string $source, string $target): void
    {
        $to = clickhouse_column('v', $target);

        static::assertSame(
            ['MODIFY COLUMN `v` ' . $target . ' SETTINGS mutations_sync = 2'],
            ColumnDiff::between('shop', clickhouse_table('orders', [$to]), clickhouse_column('v', $source), $to),
        );
    }

    #[TestWith(['Int64', 'Nullable(Int64)'])]
    #[TestWith(['Array(Int64)', 'Array(Nullable(Int64))'])]
    #[TestWith(['Tuple(a Int64)', 'Tuple(a Nullable(Int64))'])]
    #[TestWith(['LowCardinality(String)', 'LowCardinality(Nullable(String))'])]
    #[TestWith(["Enum8('a' = 1, 'b' = 2)", "Enum8('b' = 2, 'a' = 1, 'c' = -5)"])]
    #[TestWith(["Enum8('a' = 1)", "Enum16('a' = 1, 'c' = 300)"])]
    public function test_a_type_with_another_zero_value_stores_the_old_values_first_and_its_way_back(
        string $source,
        string $target,
    ): void {
        $from = clickhouse_column('v', $source);
        $to = clickhouse_column('v', $target);
        $table = clickhouse_table('orders', [$to]);
        $actions = ColumnDiff::between('shop', $table, $from, $to);

        static::assertCount(4, $actions);
        static::assertStringStartsWith(
            'MODIFY COLUMN `v` ' . $source . ' DEFAULT defaultValueOfTypeName(',
            $actions[0],
        );
        static::assertSame([
            self::MATERIALIZE,
            'MODIFY COLUMN `v` REMOVE DEFAULT',
            'MODIFY COLUMN `v` ' . $target . ' SETTINGS mutations_sync = 2',
        ], [$actions[1], $actions[2], $actions[3]]);

        $this->expectException(SchemaException::class);

        ColumnDiff::between('shop', $table, $to, $from);
    }

    #[TestWith(['Int16', 'UInt32'])]
    #[TestWith(['UInt64', 'Int64'])]
    #[TestWith(['Decimal(10, 2)', 'Decimal(12, 5)'])]
    #[TestWith(['Decimal(10, 2)', 'Decimal(12, 1)'])]
    #[TestWith(['String', 'UInt8'])]
    #[TestWith(['Date', 'DateTime'])]
    #[TestWith(['Int32', 'Array(Int64)'])]
    #[TestWith(['Array(Int32)', 'Nullable(Int64)'])]
    #[TestWith(['Map(Int32, String)', 'Map(Int64, String)'])]
    #[TestWith(['Tuple(a Int32)', 'Tuple(b Int64)'])]
    #[TestWith(['Tuple(a Int32)', 'Tuple(a Int32, b Int32)'])]
    #[TestWith(['Tuple(Int32)', 'Tuple(a Int32)'])]
    #[TestWith(["Enum8('a' = 1, 'b' = 2)", "Enum8('a' = 2, 'b' = 1)"])]
    #[TestWith(["Enum8('a' = 1)", "Enum8('b' = 1)"])]
    #[TestWith(["Enum16('a' = 1)", "Enum8('a' = 1, 'b' = 2)"])]
    #[TestWith(['FixedString(2)', 'FixedString(3)'])]
    #[TestWith(['DOUBLE PRECISION', 'Float64'])]
    #[TestWith(['Float32', 'DOUBLE PRECISION'])]
    public function test_a_type_that_is_not_proven_is_refused(string $source, string $target): void
    {
        $to = clickhouse_column('v', $target);

        $this->expectException(SchemaException::class);
        $this->expectExceptionMessageIsOrContains('cannot change from ' . $source . ' to ' . $target . ': ');

        ColumnDiff::between('shop', clickhouse_table('orders', [$to]), clickhouse_column('v', $source), $to);
    }

    #[TestWith(['Nullable(UInt32)', 'UInt32', 'the new type has no NULL'])]
    #[TestWith(['LowCardinality(Nullable(String))', 'LowCardinality(String)', 'the new type has no NULL'])]
    #[TestWith(['UInt64', 'UInt32', 'a value can be outside the new range'])]
    #[TestWith(['Nullable(Int32)', 'Nullable(Int8)', 'a value can be outside the new range'])]
    #[TestWith(["Enum8('a' = 1)", "Enum8('b' = 1)", 'an old name of the Enum is missing or has another number'])]
    #[TestWith(['String', 'UInt8', 'Flow cannot prove that each value keeps its meaning'])]
    #[TestWith(['Decimal(10, 2)', 'Decimal(12, 5)', 'Flow cannot prove that each value keeps its meaning'])]
    public function test_the_reason_of_a_refused_type(string $source, string $target, string $reason): void
    {
        $to = clickhouse_column('v', $target);

        $this->expectException(SchemaException::class);
        $this->expectExceptionMessageIs(
            "Column \"shop.orders.v\" cannot change from {$source} to {$target}: {$reason}. The change could alter values or block the table. Add a new column and copy the values in an own migration.",
        );

        ColumnDiff::between('shop', clickhouse_table('orders', [$to]), clickhouse_column('v', $source), $to);
    }

    /**
     * @return Generator<string, array{?DefaultKind, ?DefaultKind, string}>
     */
    public static function refusedKinds(): Generator
    {
        $text = ': ClickHouse stores values only for one of the two, so values would be lost or made up. Add a new column and copy the values in an own migration.';

        foreach ([
            'a plain column' => null,
            'DEFAULT' => DefaultKind::DEFAULT,
            'MATERIALIZED' => DefaultKind::MATERIALIZED,
        ] as $name => $kind) {
            yield $name . ' to ALIAS' => [$kind, DefaultKind::ALIAS, 'from ' . $name . ' to ALIAS' . $text];
            yield 'ALIAS to ' . $name => [DefaultKind::ALIAS, $kind, 'from ALIAS to ' . $name . $text];
            yield $name . ' to EPHEMERAL' => [$kind, DefaultKind::EPHEMERAL, 'from ' . $name . ' to EPHEMERAL' . $text];
        }

        yield 'EPHEMERAL to a plain column' => [
            DefaultKind::EPHEMERAL,
            null,
            'from EPHEMERAL to a plain column: ClickHouse has no statement for it. Drop the column and add it again in an own migration.',
        ];
    }

    #[DataProvider('refusedKinds')]
    public function test_a_kind_that_cannot_change(?DefaultKind $source, ?DefaultKind $target, string $message): void
    {
        $to = clickhouse_column('v', 'UInt8', $target, $target === null ? null : '1');

        $this->expectException(SchemaException::class);
        $this->expectExceptionMessageIs('Column "shop.orders.v" cannot change ' . $message);

        ColumnDiff::between(
            'shop',
            clickhouse_table('orders', [$to]),
            clickhouse_column('v', 'UInt8', $source, $source === null ? null : '1'),
            $to,
        );
    }

    public function test_memory_cannot_store_the_old_zero_value_before_a_type_change(): void
    {
        $to = clickhouse_column('v', 'Nullable(UInt8)');

        $this->expectException(SchemaException::class);
        $this->expectExceptionMessageIs(
            'Column "shop.orders.v" cannot change from UInt8 to Nullable(UInt8) in a table with engine Memory: rows from before the column was added would change. Create the table again in an own migration.',
        );

        ColumnDiff::between(
            'shop',
            clickhouse_table('orders', [$to], clickhouse_table_options(engine: 'Memory')),
            clickhouse_column('v', 'UInt8'),
            $to,
        );
    }

    public function test_an_engine_without_stored_rows_can_get_another_zero_value(): void
    {
        $to = clickhouse_column('v', 'Nullable(UInt8)');

        static::assertSame(
            ['MODIFY COLUMN `v` Nullable(UInt8) SETTINGS mutations_sync = 2'],
            ColumnDiff::between(
                'shop',
                clickhouse_table('orders', [$to], clickhouse_table_options(engine: 'Null')),
                clickhouse_column('v', 'UInt8'),
                $to,
            ),
        );
    }
}
