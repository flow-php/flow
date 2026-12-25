<?php

declare(strict_types=1);

namespace Flow\ClickHouse\Tests\Unit\Schema;

use Flow\ClickHouse\Schema\Table;
use Flow\ClickHouse\Schema\TableOptions;
use Flow\ClickHouse\Tests\Mother\TableMother;
use Generator;
use InvalidArgumentException;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\Attributes\TestWith;
use PHPUnit\Framework\TestCase;

use function Flow\ClickHouse\DSL\clickhouse_column;
use function Flow\ClickHouse\DSL\clickhouse_table;
use function Flow\ClickHouse\DSL\clickhouse_table_options;

final class TableTest extends TestCase
{
    /**
     * @return Generator<string, array{TableOptions, string}>
     */
    public static function options(): Generator
    {
        yield 'none' => [clickhouse_table_options(), 'ENGINE = MergeTree ORDER BY tuple()'];
        yield 'engine with empty brackets' => [
            clickhouse_table_options('MergeTree()'),
            'ENGINE = MergeTree ORDER BY tuple()',
        ];
        yield 'engine with a space in empty brackets' => [clickhouse_table_options('Memory ( )'), 'ENGINE = Memory'];
        yield 'one key' => [clickhouse_table_options(orderBy: ['id']), 'ENGINE = MergeTree ORDER BY (id)'];
        yield 'two keys' => [clickhouse_table_options(orderBy: ['id', 'day']), 'ENGINE = MergeTree ORDER BY (id, day)'];
        yield 'key that is an expression' => [
            clickhouse_table_options(orderBy: ['toDate(created)', '(a) + (b)']),
            'ENGINE = MergeTree ORDER BY (toDate(created), (a) + (b))',
        ];
        yield 'primary key that is a prefix of the sorting key' => [
            clickhouse_table_options(orderBy: ['id', 'day'], primaryKey: ['id']),
            'ENGINE = MergeTree PRIMARY KEY (id) ORDER BY (id, day)',
        ];
        yield 'primary key without a sorting key' => [
            clickhouse_table_options(primaryKey: ['id']),
            'ENGINE = MergeTree PRIMARY KEY (id)',
        ];
        yield 'partition' => [
            clickhouse_table_options(orderBy: ['id'], partitionBy: 'toYYYYMM(day), id'),
            'ENGINE = MergeTree PARTITION BY (toYYYYMM(day), id) ORDER BY (id)',
        ];
        yield 'sample' => [
            clickhouse_table_options(orderBy: ['id'], sampleBy: 'id'),
            'ENGINE = MergeTree ORDER BY (id) SAMPLE BY id',
        ];
        yield 'ttl' => [
            clickhouse_table_options(orderBy: ['id'], ttl: 'day + toIntervalDay(1)'),
            'ENGINE = MergeTree ORDER BY (id) TTL day + toIntervalDay(1)',
        ];
        yield 'settings' => [
            clickhouse_table_options(orderBy: ['id'], settings: ['a' => 1, 'b' => 0.1, 'c' => "it's"]),
            "ENGINE = MergeTree ORDER BY (id) SETTINGS a = 1, b = 0.1, c = 'it\\'s'",
        ];
        yield 'comment' => [
            clickhouse_table_options(orderBy: ['id'], comment: "it's a table"),
            "ENGINE = MergeTree ORDER BY (id) COMMENT 'it\\'s a table'",
        ];
        yield 'Memory' => [clickhouse_table_options('Memory'), 'ENGINE = Memory'];
        yield 'ReplacingMergeTree' => [
            clickhouse_table_options('ReplacingMergeTree(version)', ['id']),
            'ENGINE = ReplacingMergeTree(version) ORDER BY (id)',
        ];
        yield 'ReplicatedMergeTree without a key' => [
            clickhouse_table_options("ReplicatedMergeTree('/path', '{replica}')"),
            "ENGINE = ReplicatedMergeTree('/path', '{replica}') ORDER BY tuple()",
        ];
        yield 'Distributed' => [
            clickhouse_table_options("Distributed('default', 'shop', 'orders', rand())"),
            "ENGINE = Distributed('default', 'shop', 'orders', rand())",
        ];
        yield 'engine with MergeTree in an argument' => [
            clickhouse_table_options("Merge('shop', '^MergeTree')"),
            "ENGINE = Merge('shop', '^MergeTree')",
        ];
        yield 'Kafka with settings' => [
            clickhouse_table_options('Kafka', settings: [
                'kafka_broker_list' => 'localhost:9092',
                'kafka_num_consumers' => 2,
            ]),
            "ENGINE = Kafka SETTINGS kafka_broker_list = 'localhost:9092', kafka_num_consumers = 2",
        ];
    }

    #[DataProvider('options')]
    public function test_sql_of_the_options(TableOptions $options, string $sql): void
    {
        static::assertSame(
            'CREATE TABLE `orders` (`id` UInt64) ' . $sql,
            clickhouse_table('orders', [clickhouse_column('id', 'UInt64')], $options)->toSql(),
        );
    }

    #[DataProvider('options')]
    public function test_options_to_an_array_and_back(TableOptions $options, string $sql): void
    {
        static::assertEquals($options, TableOptions::fromArray($options->normalize()));
    }

    public function test_sql_of_the_small_table(): void
    {
        static::assertSame(
            'CREATE TABLE `orders` (`id` UInt64) ENGINE = MergeTree ORDER BY tuple()',
            TableMother::small()->toSql(),
        );
    }

    public function test_sql_of_the_full_table(): void
    {
        static::assertSame(
            'CREATE TABLE `shop`.`orders` ('
            . '`id` UInt64, '
            . "`day` Date DEFAULT toDate(created) COMMENT 'the day', "
            . "`created` DateTime64(3, 'UTC') CODEC(Delta(8), ZSTD(1)), "
            . '`price` Decimal(18, 2) DEFAULT 0, '
            . '`raw` String EPHEMERAL, '
            . '`raw_upper` String MATERIALIZED upper(raw), '
            . '`next_id` UInt64 ALIAS id + 1, '
            . '`note` String TTL day + toIntervalDay(1), '
            . 'INDEX idx price TYPE minmax GRANULARITY 1, '
            . 'INDEX idx_set (id, note) TYPE set(100) GRANULARITY 4, '
            . 'CONSTRAINT positive CHECK price >= 0, '
            . 'CONSTRAINT known ASSUME id > 0, '
            . 'PROJECTION by_day (SELECT day, count() GROUP BY day), '
            . "PROJECTION by_note (SELECT note, id WHERE note != 'a, (b' ORDER BY note)"
            . ') ENGINE = ReplacingMergeTree(created) '
            . 'PARTITION BY (toYYYYMM(day)) '
            . 'PRIMARY KEY (id) '
            . 'ORDER BY (id, day) '
            . 'SAMPLE BY id '
            . 'TTL day + toIntervalYear(1) '
            . 'SETTINGS index_granularity = 4096, ratio_of_defaults_for_sparse_serialization = 0.5, '
            . "storage_policy = 'default', deduplicate_merge_projection_mode = 'drop' "
            . "COMMENT 'it\\'s a table'",
            TableMother::full()->toSql(),
        );
    }

    #[TestWith(['orders', null, '`orders`'])]
    #[TestWith(['a.b`c', 'my db', '`my db`.`a.b\\`c`'])]
    public function test_drop_sql(string $name, ?string $database, string $identifier): void
    {
        $table = clickhouse_table($name, [clickhouse_column('id', 'UInt64')], database: $database);

        static::assertSame('DROP TABLE ' . $identifier, $table->toDropSql());
        static::assertSame('DROP TABLE IF EXISTS ' . $identifier, $table->toDropSqlIfExists());
    }

    public function test_sql_if_the_table_does_not_exist(): void
    {
        static::assertSame(
            'CREATE TABLE IF NOT EXISTS `shop`.`orders` (`id` UInt64) ENGINE = Memory COMMENT \'CREATE TABLE a\'',
            clickhouse_table(
                'orders',
                [clickhouse_column('id', 'UInt64')],
                clickhouse_table_options('Memory', comment: 'CREATE TABLE a'),
                'shop',
            )->toSqlIfNotExists(),
        );
    }

    #[TestWith(['orders', 'shop', '`shop`.`orders`'])]
    #[TestWith(['a`b.c', null, '`a\\`b.c`'])]
    #[TestWith(['a.b', 'my`db.x', '`my\\`db.x`.`a.b`'])]
    public function test_names_are_quoted(string $name, ?string $database, string $quoted): void
    {
        static::assertSame(
            'CREATE TABLE ' . $quoted . ' (`id` UInt64) ENGINE = Memory',
            clickhouse_table(
                $name,
                [clickhouse_column('id', 'UInt64')],
                clickhouse_table_options('Memory'),
                $database,
            )->toSql(),
        );
    }

    public function test_an_empty_comment_is_no_comment(): void
    {
        static::assertEquals(clickhouse_table_options(), clickhouse_table_options(comment: ''));
    }

    public function test_columns(): void
    {
        $id = clickhouse_column('id', 'UInt64');
        $note = clickhouse_column('note', 'String');
        $table = clickhouse_table('orders', [$id, $note]);

        static::assertSame(['id', 'note'], $table->columnNames());
        static::assertSame($note, $table->column('note'));
        static::assertTrue($table->hasColumn('id'));
        static::assertFalse($table->hasColumn('ID'));
    }

    public function test_a_column_that_the_table_does_not_have(): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessageIs('Table "shop.orders" has no column "total". Its columns: id.');

        clickhouse_table('orders', [clickhouse_column('id', 'UInt64')], database: 'shop')->column('total');
    }

    public function test_normalize(): void
    {
        static::assertSame(
            [
                'name' => 'orders',
                'columns' => [clickhouse_column('id', 'UInt64')->normalize()],
                'options' => [
                    'engine' => 'MergeTree',
                    'order_by' => [],
                    'primary_key' => [],
                    'partition_by' => null,
                    'sample_by' => null,
                    'ttl' => null,
                    'settings' => [],
                    'indexes' => [],
                    'checks' => [],
                    'projections' => [],
                    'comment' => null,
                ],
                'database' => null,
            ],
            TableMother::small()->normalize(),
        );
    }

    public function test_array_and_back(): void
    {
        static::assertEquals(TableMother::small(), Table::fromArray(TableMother::small()->normalize()));
        static::assertEquals(TableMother::full(), Table::fromArray(TableMother::full()->normalize()));
    }

    public function test_the_position_of_a_column_is_no_part_of_equality(): void
    {
        $read = TableMother::full()->normalize();
        $read['columns'][0]['position'] = 1;

        static::assertTrue(TableMother::full()->isEqual(TableMother::full()));
        static::assertTrue(TableMother::full()->isEqual(Table::fromArray($read)));
        static::assertTrue(Table::fromArray($read)->isEqual(TableMother::full()));
    }

    /**
     * @return Generator<string, array{Table, Table}>
     */
    public static function tablesThatAreNotEqual(): Generator
    {
        $id = clickhouse_column('id', 'UInt64');
        $note = clickhouse_column('note', 'String');
        $table = clickhouse_table('orders', [$id, $note]);

        yield 'name' => [$table, clickhouse_table('events', [$id, $note])];
        yield 'database' => [$table, clickhouse_table('orders', [$id, $note], database: 'shop')];
        yield 'options' => [
            $table,
            clickhouse_table('orders', [$id, $note], clickhouse_table_options(orderBy: ['id'])),
        ];
        yield 'type of a setting' => [
            clickhouse_table('orders', [$id], clickhouse_table_options(settings: ['a' => 1])),
            clickhouse_table('orders', [$id], clickhouse_table_options(settings: ['a' => '1'])),
        ];
        yield 'type of a column' => [
            $table,
            clickhouse_table('orders', [$id, clickhouse_column('note', 'Nullable(String)')]),
        ];
        yield 'order of the columns' => [$table, clickhouse_table('orders', [$note, $id])];
        yield 'one column more' => [$table, clickhouse_table('orders', [$id, $note, clickhouse_column('a', 'Int8')])];
        yield 'one column less' => [$table, clickhouse_table('orders', [$id])];
    }

    #[DataProvider('tablesThatAreNotEqual')]
    public function test_tables_that_are_not_equal(Table $table, Table $other): void
    {
        static::assertFalse($table->isEqual($other));
        static::assertFalse($other->isEqual($table));
    }

    public function test_from_array_with_the_name_and_the_columns(): void
    {
        static::assertEquals(TableMother::small(), Table::fromArray([
            'name' => 'orders',
            'columns' => [['name' => 'id', 'type' => 'UInt64']],
        ]));
    }

    public function test_a_table_without_columns(): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessageIs('Table "orders" has no columns. A ClickHouse table needs at least one.');

        clickhouse_table('orders', []);
    }

    #[TestWith(["index_granularity = 1 COMMENT 'x' --"])]
    #[TestWith(["ttl_only_drop_parts\n"])]
    #[TestWith([''])]
    public function test_a_setting_name_that_is_not_a_word(string $name): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessageIs(
            "\"{$name}\" is not the name of a table setting. A name has only letters, digits and underscores, for example index_granularity.",
        );

        clickhouse_table_options(settings: ['index_granularity' => 1, $name => 1]);
    }

    #[TestWith(['MergeTree', true, false])]
    #[TestWith(['ReplacingMergeTree(version)', true, false])]
    #[TestWith(["ReplicatedMergeTree('/path', 'replica')", true, true])]
    #[TestWith(['Memory', false, false])]
    #[TestWith(["Merge(currentDatabase(), '^MergeTree')", false, false])]
    public function test_the_family_of_the_engine(string $engine, bool $isMergeTree, bool $isReplicated): void
    {
        $options = clickhouse_table_options($engine);

        static::assertSame($isMergeTree, $options->isMergeTree());
        static::assertSame($isReplicated, $options->isReplicated());
    }

    public function test_with_engine_changes_only_the_engine(): void
    {
        $options = TableMother::full()->options;

        static::assertSame(['engine' => 'Memory'] + $options->normalize(), $options->withEngine('Memory')->normalize());
    }

    public function test_with_name_changes_only_the_name(): void
    {
        $table = TableMother::full('orders', 'shop');

        static::assertSame(['name' => 'events'] + $table->normalize(), $table->withName('events')->normalize());
    }

    public function test_two_columns_of_one_name(): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessageIs('Table "orders" has two columns named "id". Give each column its own name.');

        clickhouse_table('orders', [
            clickhouse_column('id', 'UInt64'),
            clickhouse_column('note', 'String'),
            clickhouse_column('id', 'String'),
        ]);
    }

    #[TestWith(['', null, ''])]
    #[TestWith(['orders', '', ''])]
    #[TestWith(["a\0", null, "a\0"])]
    #[TestWith(['orders', "a\0", "a\0"])]
    public function test_a_name_that_clickhouse_cannot_have(string $name, ?string $database, string $refused): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessageIs(
            'Name "' . $refused . '" cannot be used in ClickHouse. A name needs at least one character and no NUL.',
        );

        clickhouse_table($name, [clickhouse_column('id', 'UInt64')], database: $database);
    }
}
