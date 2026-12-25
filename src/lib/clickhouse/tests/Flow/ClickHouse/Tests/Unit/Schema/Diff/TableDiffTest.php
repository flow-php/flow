<?php

declare(strict_types=1);

namespace Flow\ClickHouse\Tests\Unit\Schema\Diff;

use Flow\ClickHouse\Exception\SchemaException;
use Flow\ClickHouse\Schema\Column;
use Flow\ClickHouse\Schema\DefaultKind;
use Flow\ClickHouse\Schema\Diff\NoRenameStrategy;
use Flow\ClickHouse\Schema\Diff\SimilarNameRenameStrategy;
use Flow\ClickHouse\Schema\Diff\TableDiff;
use Flow\ClickHouse\Schema\Table;
use Flow\ClickHouse\Schema\TableOptions;
use Flow\ClickHouse\Tests\Mother\TableMother;
use Generator;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\Attributes\TestWith;
use PHPUnit\Framework\TestCase;

use function array_map;
use function array_values;
use function explode;
use function Flow\ClickHouse\DSL\clickhouse_column;
use function Flow\ClickHouse\DSL\clickhouse_table;
use function Flow\ClickHouse\DSL\clickhouse_table_options;
use function in_array;

final class TableDiffTest extends TestCase
{
    /**
     * @return Generator<string, array{list<Column>, list<Column>, list<string>}>
     */
    public static function columns(): Generator
    {
        $id = clickhouse_column('id', 'UInt64');
        $note = clickhouse_column('note', 'String');
        $day = clickhouse_column('day', 'Date', DefaultKind::DEFAULT, 'today()', 'the day');

        yield 'added at the first place' => [
            [$id],
            [$day, $id],
            ["ADD COLUMN `day` Date DEFAULT today() COMMENT 'the day' FIRST"],
        ];
        yield 'added in the middle' => [
            [$id, $note],
            [$id, $day, $note],
            [
                "ADD COLUMN `day` Date DEFAULT today() COMMENT 'the day' AFTER `id`",
            ],
        ];
        yield 'two added at the end' => [
            [$id],
            [$id, $note, clickhouse_column('n', 'Int8')],
            [
                'ADD COLUMN `note` String AFTER `id`',
                'ADD COLUMN `n` Int8 AFTER `note`',
            ],
        ];
        yield 'removed' => [[$id, $note], [$id], ['DROP COLUMN `note`']];
        yield 'another order' => [[$id, $note], [$note, $id], []];
        yield 'renamed' => [
            [$id,                               $note],
            [$id,                               clickhouse_column('notes', 'String')],
            ['RENAME COLUMN `note` TO `notes`'],
        ];
        yield 'renamed and changed' => [
            [$id,                                 $note],
            [$id,                                 clickhouse_column('no`tes', 'String', comment: 'c')],
            ['RENAME COLUMN `note` TO `no\`tes`', "COMMENT COLUMN `no\`tes` 'c'"],
        ];
        yield 'another type is no rename' => [
            [$id,                                  $note],
            [$id,                                  clickhouse_column('notes', 'Int8')],
            ['ADD COLUMN `notes` Int8 AFTER `id`', 'DROP COLUMN `note`'],
        ];
        yield 'another default is no rename' => [
            [$id,                                                $note],
            [$id,                                                clickhouse_column(
                'notes',
                'String',
                DefaultKind::DEFAULT,
                "'a'",
            )],
            ["ADD COLUMN `notes` String DEFAULT 'a' AFTER `id`", 'DROP COLUMN `note`'],
        ];
        yield 'changed' => [
            [$id,                         $note],
            [$id,                         clickhouse_column('note', 'String', comment: 'c')],
            ["COMMENT COLUMN `note` 'c'"],
        ];
        yield 'renamed, and the default of another column uses it' => [
            [
                $id,
                clickhouse_column('total', 'Int8'),
                clickhouse_column('total_net', 'Int16', DefaultKind::DEFAULT, 'total'),
            ],
            [
                $id,
                clickhouse_column('totals', 'Int8'),
                clickhouse_column('total_net', 'Int16', DefaultKind::DEFAULT, 'totals'),
            ],
            ['RENAME COLUMN `total` TO `totals`'],
        ];
        yield 'renamed, and the changed default of another column uses it' => [
            [$id, clickhouse_column('total', 'Int8'), clickhouse_column('n', 'Int16', DefaultKind::DEFAULT, 'total')],
            [
                $id,
                clickhouse_column('totals', 'Int8'),
                clickhouse_column('n', 'Int16', DefaultKind::DEFAULT, 'totals + 1'),
            ],
            [
                'RENAME COLUMN `total` TO `totals`',
                'MATERIALIZE COLUMN `n` SETTINGS mutations_sync = 2',
                'MODIFY COLUMN `n` Int16 DEFAULT totals + 1',
            ],
        ];
        yield 'renamed, and the TTL of another column uses it' => [
            [$id, clickhouse_column('at', 'Date'), clickhouse_column('n', 'Int16', ttl: 'at + toIntervalDay(1)')],
            [
                $id,
                clickhouse_column('made at', 'Date'),
                clickhouse_column('n', 'Int16', ttl: '`made at` + toIntervalDay(1)'),
            ],
            ['RENAME COLUMN `at` TO `made at`'],
        ];
    }

    /**
     * @param list<Column> $source
     * @param list<Column> $target
     * @param list<string> $actions
     */
    #[DataProvider('columns')]
    public function test_columns(array $source, array $target, array $actions): void
    {
        static::assertSame(
            array_map(static fn(string $action): string => 'ALTER TABLE `shop`.`orders` ' . $action, $actions),
            TableDiff::between(
                'shop',
                clickhouse_table('orders', $source),
                clickhouse_table('orders', $target),
                new SimilarNameRenameStrategy(),
            )->statements,
        );
    }

    /**
     * @return Generator<string, array{TableOptions, TableOptions, list<string>}>
     */
    public static function options(): Generator
    {
        $none = clickhouse_table_options();
        $index = 'i note TYPE set(1) GRANULARITY 1';
        $check = 'c CHECK id > 0';
        $projection = 'p (SELECT note ORDER BY note)';

        yield 'index added' => [
            $none,
            clickhouse_table_options(indexes: [$index]),
            [
                'ADD INDEX ' . $index,
                'MATERIALIZE INDEX i SETTINGS mutations_sync = 2',
            ],
        ];
        yield 'index removed' => [clickhouse_table_options(indexes: [$index]), $none, ['DROP INDEX i']];
        yield 'index changed' => [
            clickhouse_table_options(indexes: [$index]),
            clickhouse_table_options(indexes: ['i note TYPE set(2) GRANULARITY 1']),
            [
                'DROP INDEX i',
                'ADD INDEX i note TYPE set(2) GRANULARITY 1',
                'MATERIALIZE INDEX i SETTINGS mutations_sync = 2',
            ],
        ];
        yield 'index with a name in backticks' => [
            clickhouse_table_options(indexes: ['`i \` x` note TYPE minmax GRANULARITY 1']),
            $none,
            ['DROP INDEX `i \` x`'],
        ];
        yield 'check added' => [$none, clickhouse_table_options(checks: [$check]), ['ADD CONSTRAINT ' . $check]];
        yield 'check removed' => [clickhouse_table_options(checks: [$check]), $none, ['DROP CONSTRAINT c']];
        yield 'check changed' => [
            clickhouse_table_options(checks: [$check]),
            clickhouse_table_options(checks: ['c ASSUME id > 0']),
            ['DROP CONSTRAINT c', 'ADD CONSTRAINT c ASSUME id > 0'],
        ];
        yield 'projection added' => [
            $none,
            clickhouse_table_options(projections: [$projection]),
            [
                'ADD PROJECTION ' . $projection,
                'MATERIALIZE PROJECTION p SETTINGS mutations_sync = 2',
            ],
        ];
        yield 'projection removed' => [
            clickhouse_table_options(projections: [$projection]),
            $none,
            ['DROP PROJECTION p'],
        ];
        yield 'projection changed' => [
            clickhouse_table_options(projections: [$projection]),
            clickhouse_table_options(projections: ['p (SELECT id ORDER BY note)']),
            [
                'DROP PROJECTION p',
                'ADD PROJECTION p (SELECT id ORDER BY note)',
                'MATERIALIZE PROJECTION p SETTINGS mutations_sync = 2',
            ],
        ];
        yield 'another order of the indexes' => [
            clickhouse_table_options(indexes: [$index, 'j id TYPE minmax GRANULARITY 1']),
            clickhouse_table_options(indexes: ['j id TYPE minmax GRANULARITY 1', $index]),
            [],
        ];
        yield 'TTL added' => [
            $none,
            clickhouse_table_options(ttl: 'day + toIntervalDay(1)'),
            ['MODIFY TTL day + toIntervalDay(1)'],
        ];
        yield 'TTL changed' => [
            clickhouse_table_options(ttl: 'day + toIntervalDay(1)'),
            clickhouse_table_options(ttl: 'day + toIntervalDay(2)'),
            ['MODIFY TTL day + toIntervalDay(2)'],
        ];
        yield 'TTL removed' => [clickhouse_table_options(ttl: 'day + toIntervalDay(1)'), $none, ['REMOVE TTL']];
        yield 'settings added, changed and removed' => [
            clickhouse_table_options(settings: ['a' => 1, 'b' => 1, 'c' => 1]),
            clickhouse_table_options(settings: ['b' => 1, 'c' => 0.5, 'd' => "x'"]),
            ['MODIFY SETTING c = 0.5', "MODIFY SETTING d = 'x\\''", 'RESET SETTING a'],
        ];
        yield 'the default of index_granularity, written' => [
            $none,
            clickhouse_table_options(settings: ['index_granularity' => 8192]),
            [],
        ];
        yield 'SAMPLE BY added' => [$none, clickhouse_table_options(sampleBy: 'id'), ['MODIFY SAMPLE BY id']];
        yield 'SAMPLE BY removed' => [clickhouse_table_options(sampleBy: 'id'), $none, ['REMOVE SAMPLE BY']];
        yield 'comment added' => [$none, clickhouse_table_options(comment: "it's"), ["MODIFY COMMENT 'it\\'s'"]];
        yield 'comment removed' => [clickhouse_table_options(comment: 'a'), $none, ["MODIFY COMMENT ''"]];
    }

    /**
     * @param list<string> $actions
     */
    #[DataProvider('options')]
    public function test_options(TableOptions $source, TableOptions $target, array $actions): void
    {
        $columns = [clickhouse_column('id', 'UInt64'), clickhouse_column('note', 'String')];

        static::assertSame(
            array_map(static fn(string $action): string => 'ALTER TABLE `shop`.`orders` ' . $action, $actions),
            TableDiff::between(
                'shop',
                clickhouse_table('orders', $columns, $source),
                clickhouse_table('orders', $columns, $target),
                new NoRenameStrategy(),
            )->statements,
        );
    }

    public function test_a_table_and_itself(): void
    {
        static::assertSame(
            [],
            TableDiff::between('shop', TableMother::full(), TableMother::full(), new NoRenameStrategy())->statements,
        );
    }

    public function test_the_order_of_the_statements_and_if_exists_on_every_drop(): void
    {
        static::assertSame(
            [
                'ALTER TABLE `sh\`op`.`or\`ders` RENAME COLUMN `note` TO `notes`',
                'ALTER TABLE `sh\`op`.`or\`ders` DROP INDEX IF EXISTS i',
                'ALTER TABLE `sh\`op`.`or\`ders` DROP CONSTRAINT IF EXISTS c',
                'ALTER TABLE `sh\`op`.`or\`ders` DROP PROJECTION IF EXISTS p',
                'ALTER TABLE `sh\`op`.`or\`ders` ADD COLUMN `new` Date AFTER `id`',
                "ALTER TABLE `sh\`op`.`or\`ders` COMMENT COLUMN `id` 'c'",
                'ALTER TABLE `sh\`op`.`or\`ders` DROP COLUMN IF EXISTS `old`',
                'ALTER TABLE `sh\`op`.`or\`ders` ADD INDEX i id TYPE minmax GRANULARITY 1',
                'ALTER TABLE `sh\`op`.`or\`ders` MATERIALIZE INDEX i SETTINGS mutations_sync = 2',
                'ALTER TABLE `sh\`op`.`or\`ders` ADD CONSTRAINT c CHECK id > 1',
                'ALTER TABLE `sh\`op`.`or\`ders` ADD PROJECTION p (SELECT id ORDER BY old)',
                'ALTER TABLE `sh\`op`.`or\`ders` MATERIALIZE PROJECTION p SETTINGS mutations_sync = 2',
                "ALTER TABLE `sh\`op`.`or\`ders` MODIFY COMMENT 't'",
            ],
            TableDiff::between(
                'sh`op',
                clickhouse_table(
                    'or`ders',
                    [
                        clickhouse_column('id', 'UInt64'),
                        clickhouse_column('note', 'String'),
                        clickhouse_column('old', 'Int8'),
                    ],
                    clickhouse_table_options(
                        indexes: ['i id TYPE minmax GRANULARITY 2'],
                        checks: ['c CHECK id > 0'],
                        projections: ['p (SELECT id ORDER BY id)'],
                    ),
                ),
                clickhouse_table(
                    'or`ders',
                    [
                        clickhouse_column('id', 'UInt64', comment: 'c'),
                        clickhouse_column('new', 'Date'),
                        clickhouse_column('notes', 'String'),
                    ],
                    clickhouse_table_options(
                        indexes: ['i id TYPE minmax GRANULARITY 1'],
                        checks: ['c CHECK id > 1'],
                        projections: ['p (SELECT id ORDER BY old)'],
                        comment: 't',
                    ),
                ),
                new SimilarNameRenameStrategy(),
                dropIfExists: true,
            )->statements,
        );
    }

    /**
     * @return Generator<string, array{TableOptions, TableOptions, list<string>}>
     */
    public static function partsWithARenamedColumn(): Generator
    {
        yield 'equal after the rename' => [
            clickhouse_table_options(
                ttl: 'today() + total',
                indexes: ['total total TYPE minmax GRANULARITY 1'],
                checks: ['c CHECK `total` > 0 AND total_net > 0'],
            ),
            clickhouse_table_options(
                ttl: 'today() + totals',
                indexes: ['total totals TYPE minmax GRANULARITY 1'],
                checks: ['c CHECK totals > 0 AND total_net > 0'],
            ),
            [],
        ];
        yield 'changed too' => [
            clickhouse_table_options(checks: ['c CHECK total > 0']),
            clickhouse_table_options(checks: ['c CHECK totals > 1']),
            [
                'ALTER TABLE `shop`.`orders` DROP CONSTRAINT c',
                'ALTER TABLE `shop`.`orders` ADD CONSTRAINT c CHECK totals > 1',
            ],
        ];
    }

    /**
     * @param list<string> $statements
     */
    #[DataProvider('partsWithARenamedColumn')]
    public function test_a_part_that_uses_a_renamed_column(
        TableOptions $source,
        TableOptions $target,
        array $statements,
    ): void {
        static::assertSame(
            ['ALTER TABLE `shop`.`orders` RENAME COLUMN `total` TO `totals`', ...$statements],
            TableDiff::between(
                'shop',
                clickhouse_table('orders', [clickhouse_column('total', 'Int8')], $source),
                clickhouse_table('orders', [clickhouse_column('totals', 'Int8')], $target),
                new SimilarNameRenameStrategy(),
            )->statements,
        );
    }

    #[TestWith(['by_total (SELECT total ORDER BY total)'])]
    #[TestWith(['by_total (SELECT * ORDER BY id)'])]
    public function test_a_renamed_column_of_a_projection(string $projection): void
    {
        $this->expectException(SchemaException::class);
        $this->expectExceptionMessageIs(
            'Column "shop.orders.total" is used by projection "by_total", so ClickHouse cannot rename it. Drop the projection, rename the column and add the projection again in an own migration.',
        );

        TableDiff::between(
            'shop',
            clickhouse_table(
                'orders',
                [clickhouse_column('total', 'Int8')],
                clickhouse_table_options(projections: [$projection]),
            ),
            clickhouse_table('orders', [clickhouse_column('totals', 'Int8')]),
            new SimilarNameRenameStrategy(),
        );
    }

    /**
     * @return Generator<string, array{TableOptions, TableOptions, string}>
     */
    public static function keys(): Generator
    {
        yield 'ORDER BY' => [
            clickhouse_table_options(orderBy: ['id']),
            clickhouse_table_options(orderBy: ['customer_id', 'id']),
            'ORDER BY of table "shop.orders" from (id) to (customer_id, id)',
        ];
        yield 'PRIMARY KEY' => [
            clickhouse_table_options(orderBy: ['id', 'day'], primaryKey: ['id']),
            clickhouse_table_options(orderBy: ['id', 'day']),
            'PRIMARY KEY of table "shop.orders" from (id) to none',
        ];
        yield 'PARTITION BY' => [
            clickhouse_table_options(),
            clickhouse_table_options(partitionBy: 'toYYYYMM(day)'),
            'PARTITION BY of table "shop.orders" from none to toYYYYMM(day)',
        ];
        yield 'engine' => [
            clickhouse_table_options(),
            clickhouse_table_options(engine: 'ReplacingMergeTree(day)'),
            'ENGINE of table "shop.orders" from MergeTree to ReplacingMergeTree(day)',
        ];
    }

    #[DataProvider('keys')]
    public function test_a_changed_key_or_engine(TableOptions $source, TableOptions $target, string $change): void
    {
        $columns = [clickhouse_column('id', 'UInt64')];

        $this->expectException(SchemaException::class);
        $this->expectExceptionMessageIs(
            'ClickHouse cannot change '
            . $change
            . ' and keep its data. Create a new table, stop the writers, copy the rows, then swap both tables. Write these steps in an own migration.',
        );

        TableDiff::between(
            'shop',
            clickhouse_table('orders', $columns, $source),
            clickhouse_table('orders', $columns, $target),
            new NoRenameStrategy(),
        );
    }

    /**
     * @param array<string, int> $source
     * @param array<string, int> $target
     */
    #[TestWith([['index_granularity' => 8192], ['index_granularity' => 4096], '8192 to 4096'])]
    #[TestWith([[], ['index_granularity' => 4096], '8192 to 4096'])]
    #[TestWith([['index_granularity' => 4096], [], '4096 to 8192'])]
    public function test_a_changed_index_granularity(array $source, array $target, string $change): void
    {
        $columns = [clickhouse_column('id', 'UInt64')];

        $this->expectException(SchemaException::class);
        $this->expectExceptionMessageIs(
            'ClickHouse cannot change the setting index_granularity of table "shop.orders" from '
            . $change
            . '. The table must be created again. Write the steps in an own migration.',
        );

        TableDiff::between(
            'shop',
            clickhouse_table('orders', $columns, clickhouse_table_options(settings: $source)),
            clickhouse_table('orders', $columns, clickhouse_table_options(settings: $target)),
            new NoRenameStrategy(),
        );
    }

    /**
     * @return Generator<string, array{TableOptions}>
     */
    public static function keysWithTheColumn(): Generator
    {
        yield 'ORDER BY' => [clickhouse_table_options(orderBy: ['id', 'toDate(ts)'])];
        yield 'PRIMARY KEY' => [clickhouse_table_options(primaryKey: ['ts'])];
        yield 'PARTITION BY' => [clickhouse_table_options(partitionBy: 'toYYYYMM(`ts`)')];
        yield 'SAMPLE BY' => [clickhouse_table_options(sampleBy: 'intHash32(ts)')];
        yield 'text literal' => [clickhouse_table_options(partitionBy: "id = 'the ts'")];
    }

    #[DataProvider('keysWithTheColumn')]
    public function test_a_renamed_key_column(TableOptions $options): void
    {
        $this->expectException(SchemaException::class);
        $this->expectExceptionMessageIs(
            'Column "shop.orders.ts" is part of a key, so ClickHouse cannot rename it. Create a new table, stop the writers, copy the rows, then swap both tables. Write these steps in an own migration.',
        );

        TableDiff::between(
            'shop',
            clickhouse_table('orders', [clickhouse_column('ts', 'Date')], $options),
            clickhouse_table('orders', [clickhouse_column('tss', 'Date')], $options),
            new SimilarNameRenameStrategy(),
        );
    }

    #[DataProvider('keysWithTheColumn')]
    public function test_a_removed_key_column(TableOptions $options): void
    {
        $id = clickhouse_column('id', 'UInt64');

        $this->expectException(SchemaException::class);
        $this->expectExceptionMessageIs(
            'Column "shop.orders.ts" is part of a key, so ClickHouse cannot drop it. Create a new table, stop the writers, copy the rows, then swap both tables. Write these steps in an own migration.',
        );

        TableDiff::between(
            'shop',
            clickhouse_table('orders', [$id, clickhouse_column('ts', 'Date')], $options),
            clickhouse_table('orders', [$id], $options),
            new NoRenameStrategy(),
        );
    }

    #[DataProvider('keysWithTheColumn')]
    public function test_a_key_column_with_another_type(TableOptions $options): void
    {
        $this->expectException(SchemaException::class);
        $this->expectExceptionMessageIs(
            'Column "shop.orders.ts" is part of a key, so ClickHouse cannot change its type. Create a new table, stop the writers, copy the rows, then swap both tables. Write these steps in an own migration.',
        );

        TableDiff::between(
            'shop',
            clickhouse_table('orders', [clickhouse_column('ts', 'UInt8')], $options),
            clickhouse_table('orders', [clickhouse_column('ts', 'UInt16')], $options),
            new NoRenameStrategy(),
        );
    }

    public function test_a_key_column_with_a_comment_and_a_column_with_a_similar_name(): void
    {
        $options = clickhouse_table_options(orderBy: ['ts']);

        static::assertSame(
            [
                "ALTER TABLE `shop`.`orders` COMMENT COLUMN `ts` 'c'",
                'ALTER TABLE `shop`.`orders` DROP COLUMN `ts_id`',
            ],
            TableDiff::between(
                'shop',
                clickhouse_table(
                    'orders',
                    [clickhouse_column('ts', 'Date'), clickhouse_column('ts_id', 'Int8')],
                    $options,
                ),
                clickhouse_table('orders', [clickhouse_column('ts', 'Date', comment: 'c')], $options),
                new NoRenameStrategy(),
            )->statements,
        );
    }

    /**
     * @return Generator<string, array{string, Table, Table, bool}>
     */
    public static function engines(): Generator
    {
        $id = clickhouse_column('id', 'UInt64');
        $note = clickhouse_column('note', 'String');

        foreach ([
            'ReplicatedReplacingMergeTree(version)' => [
                'column',
                'comment',
                'index',
                'rename',
                'reset',
                'setting',
                'ttl',
            ],
            'Memory' => ['column', 'comment', 'rename', 'setting'],
            'Null' => ['column', 'comment'],
            "Buffer('shop', 'a', 1, 1, 1, 1, 1, 1, 1)" => ['column', 'comment'],
            "Merge('shop', '^a')" => ['column', 'comment'],
            "Distributed('c', 'shop', 'a')" => ['column', 'comment'],
            'Log' => ['comment'],
            'TinyLog' => ['comment'],
            'StripeLog' => ['comment'],
            'Kafka' => ['comment'],
            'Set' => ['comment'],
            'Join(ANY, LEFT, id)' => ['comment'],
            "File('CSV')" => ['comment'],
            "URL('http://localhost', 'CSV')" => ['comment'],
            'EmbeddedRocksDB' => [],
        ] as $engine => $accepted) {
            $table = clickhouse_table('orders', [$id, $note], clickhouse_table_options(engine: $engine));

            foreach ([
                'column' => clickhouse_table('orders', [$id], clickhouse_table_options(engine: $engine)),
                'comment' => clickhouse_table(
                    'orders',
                    [$id, $note],
                    clickhouse_table_options(engine: $engine, comment: 'c'),
                ),
                'index' => clickhouse_table(
                    'orders',
                    [$id, $note],
                    clickhouse_table_options(engine: $engine, indexes: ['i id TYPE minmax GRANULARITY 1']),
                ),
                'rename' => clickhouse_table(
                    'orders',
                    [$id, clickhouse_column('notes', 'String')],
                    clickhouse_table_options(engine: $engine),
                ),
                'setting' => clickhouse_table(
                    'orders',
                    [$id, $note],
                    clickhouse_table_options(engine: $engine, settings: ['a' => 1]),
                ),
                'ttl' => clickhouse_table(
                    'orders',
                    [$id, $note],
                    clickhouse_table_options(engine: $engine, ttl: 'day'),
                ),
            ] as $change => $target) {
                yield $engine . ', ' . $change => [$engine, $table, $target, in_array($change, $accepted, true)];
            }

            yield $engine . ', reset' => [
                $engine,
                clickhouse_table('orders', [$id, $note], clickhouse_table_options(engine: $engine, settings: [
                    'a' => 1,
                ])),
                $table,
                in_array('reset', $accepted, true),
            ];
        }
    }

    #[DataProvider('engines')]
    public function test_the_forms_of_an_engine(string $engine, Table $source, Table $target, bool $isAccepted): void
    {
        if (!$isAccepted) {
            $this->expectException(SchemaException::class);
            $this->expectExceptionMessageIsOrContains(' its engine ' . explode('(', $engine)[0]);
        }

        static::assertNotSame(
            [],
            TableDiff::between(
                'shop',
                $source,
                $target,
                new SimilarNameRenameStrategy(),
                databaseEngine: 'Replicated',
            )->statements,
        );
    }

    #[TestWith([
        'Memory',
        'Flow cannot write MODIFY TTL for table "shop.orders": its engine Memory takes only COMMENT COLUMN, MODIFY COMMENT, ADD COLUMN, DROP COLUMN, MODIFY COLUMN, RENAME COLUMN, MODIFY SETTING. Drop and create the table in an own migration.',
    ])]
    #[TestWith([
        "URL('http://localhost', 'CSV')",
        'Flow cannot write MODIFY TTL for table "shop.orders": its engine URL takes only COMMENT COLUMN, MODIFY COMMENT. Drop and create the table in an own migration.',
    ])]
    #[TestWith([
        'EmbeddedRocksDB',
        'Flow cannot write MODIFY TTL for table "shop.orders": Flow knows no safe ALTER for its engine EmbeddedRocksDB. Drop and create the table in an own migration.',
    ])]
    public function test_a_column_ttl_outside_the_mergetree_family(string $engine, string $message): void
    {
        $options = clickhouse_table_options(engine: $engine);

        $this->expectException(SchemaException::class);
        $this->expectExceptionMessageIs($message);

        TableDiff::between(
            'shop',
            clickhouse_table('orders', [clickhouse_column('v', 'UInt8')], $options),
            clickhouse_table('orders', [clickhouse_column('v', 'UInt8', ttl: 'day')], $options),
            new NoRenameStrategy(),
        );
    }

    public function test_the_statements_of_a_replicated_table_wait_for_all_replicas(): void
    {
        $id = clickhouse_column('id', 'UInt64');
        $engine = "ReplicatedReplacingMergeTree('/p', '{r}', `version`)";

        static::assertSame(array_map(static fn(string $action): string => 'ALTER TABLE `shop`.`orders` ' . $action, [
            'RENAME COLUMN `note` TO `notes` SETTINGS alter_sync = 2',
            'DROP INDEX i SETTINGS alter_sync = 2',
            'DROP CONSTRAINT c SETTINGS alter_sync = 2',
            'DROP PROJECTION p SETTINGS alter_sync = 2',
            'ADD COLUMN `new` Date AFTER `id` SETTINGS alter_sync = 2',
            "MODIFY COLUMN `id` UInt64 COMMENT 'c' SETTINGS alter_sync = 2",
            'DROP COLUMN `old` SETTINGS alter_sync = 2',
            'ADD INDEX i id TYPE minmax GRANULARITY 1 SETTINGS alter_sync = 2',
            'MATERIALIZE INDEX i SETTINGS mutations_sync = 2, alter_sync = 2',
            'ADD CONSTRAINT c CHECK id > 1 SETTINGS alter_sync = 2',
            'ADD PROJECTION p (SELECT id ORDER BY new) SETTINGS alter_sync = 2',
            'MATERIALIZE PROJECTION p SETTINGS mutations_sync = 2, alter_sync = 2',
            'MODIFY SAMPLE BY id SETTINGS alter_sync = 2',
            'MODIFY TTL new SETTINGS alter_sync = 2',
        ]), TableDiff::between('shop', clickhouse_table('orders', [$id, clickhouse_column('note', 'String'), clickhouse_column('old', 'Int8')], clickhouse_table_options(engine: $engine, indexes: ['i id TYPE minmax GRANULARITY 2'], checks: ['c CHECK id > 0'], projections: ['p (SELECT id ORDER BY id)'])), clickhouse_table('orders', [
            clickhouse_column('id', 'UInt64', comment: 'c'),
            clickhouse_column('new', 'Date'),
            clickhouse_column('notes', 'String'),
        ], clickhouse_table_options(engine: "ReplicatedReplacingMergeTree('/p', '{r}', version)", sampleBy: 'id', ttl: 'new', indexes: ['i id TYPE minmax GRANULARITY 1'], checks: ['c CHECK id > 1'], projections: ['p (SELECT id ORDER BY new)'])), new SimilarNameRenameStrategy())->statements);
    }

    public function test_a_column_drop_of_a_replicated_table_is_one_of_its_statements(): void
    {
        $id = clickhouse_column('id', 'UInt64');
        $options = clickhouse_table_options(engine: 'ReplicatedMergeTree');
        $diff = TableDiff::between(
            'shop',
            clickhouse_table('orders', [$id, clickhouse_column('old', 'Int8')], $options),
            clickhouse_table('orders', [$id], $options),
            new NoRenameStrategy(),
        );

        static::assertSame(
            ['old' => 'ALTER TABLE `shop`.`orders` DROP COLUMN `old` SETTINGS alter_sync = 2'],
            $diff->columnDrops,
        );
        static::assertSame($diff->statements, array_values($diff->columnDrops));
    }

    #[TestWith(['MergeTree'])]
    #[TestWith(['Memory'])]
    #[TestWith(["Distributed('c', 'shop', 'x')"])]
    public function test_a_table_that_is_not_replicated_waits_for_no_replica(string $engine): void
    {
        $id = clickhouse_column('id', 'UInt64');
        $options = clickhouse_table_options(engine: $engine);

        static::assertSame(
            ['ALTER TABLE `shop`.`orders` ADD COLUMN `new` Date AFTER `id`'],
            TableDiff::between(
                'shop',
                clickhouse_table('orders', [$id], $options),
                clickhouse_table('orders', [$id, clickhouse_column('new', 'Date')], $options),
                new NoRenameStrategy(),
            )->statements,
        );
    }

    /**
     * @return Generator<string, array{TableOptions, TableOptions, string, string}>
     */
    public static function changes_of_one_replica(): Generator
    {
        $engine = 'ReplicatedMergeTree';
        $none = clickhouse_table_options(engine: $engine);
        $setting = clickhouse_table_options(engine: $engine, settings: ['a' => 1]);

        yield 'comment' => [
            $none,
            clickhouse_table_options(engine: $engine, comment: 'c'),
            'MODIFY COMMENT',
            " 'c'",
        ];
        yield 'setting changed' => [$none, $setting, 'MODIFY SETTING', ' a = 1'];
        yield 'setting removed' => [$setting, $none, 'RESET SETTING', ' a'];
    }

    #[DataProvider('changes_of_one_replica')]
    public function test_a_change_of_one_replica_in_a_replicated_database(
        TableOptions $source,
        TableOptions $target,
        string $form,
        string $value,
    ): void {
        $columns = [clickhouse_column('id', 'UInt64')];

        static::assertSame(
            ['ALTER TABLE `shop`.`orders` ' . $form . $value . ' SETTINGS alter_sync = 2'],
            TableDiff::between(
                'shop',
                clickhouse_table('orders', $columns, $source),
                clickhouse_table('orders', $columns, $target),
                new NoRenameStrategy(),
                databaseEngine: 'Replicated',
            )->statements,
        );
    }

    #[DataProvider('changes_of_one_replica')]
    public function test_a_change_of_one_replica_in_another_database(
        TableOptions $source,
        TableOptions $target,
        string $form,
        string $value,
    ): void {
        $columns = [clickhouse_column('id', 'UInt64')];

        try {
            TableDiff::between(
                'shop',
                clickhouse_table('orders', $columns, $source),
                clickhouse_table('orders', $columns, $target),
                new NoRenameStrategy(),
            );
            static::fail($form . $value . ' was not refused.');
        } catch (SchemaException $e) {
            static::assertSame(
                'Table "shop.orders" is replicated, and ClickHouse keeps '
                . $form
                . ' on one replica only. Run it with ON CLUSTER in an own migration.',
                $e->getMessage(),
            );
        }
    }

    #[TestWith([
        "Distributed('default', 'shop', 'x', cityHash64(id))",
        "Distributed('default', 'shop', 'x', cityHash64('id'))",
    ])]
    #[TestWith(["Merge('shop', '^x')", "Merge(shop, '^y')"])]
    #[TestWith(["Merge('shop', '^x')", "Merge(REGEXP('shop'), '^x')"])]
    #[TestWith(['Join(`ANY`, `LEFT`, `id`)', 'Join(ANY, LEFT, id, note)'])]
    public function test_another_argument_of_an_engine(string $source, string $target): void
    {
        $columns = [clickhouse_column('id', 'UInt64')];

        $this->expectException(SchemaException::class);
        $this->expectExceptionMessageIsOrContains(
            'cannot change ENGINE of table "shop.orders" from ' . $source . ' to ' . $target . ' and',
        );

        TableDiff::between(
            'shop',
            clickhouse_table('orders', $columns, clickhouse_table_options($source)),
            clickhouse_table('orders', $columns, clickhouse_table_options($target)),
            new NoRenameStrategy(),
        );
    }

    #[TestWith(['`Null`', 'Null'])]
    #[TestWith(["Merge('shop', '^x')", "Merge(shop, '^x')"])]
    #[TestWith(["Merge('my shop', '^x')", "Merge(`my shop`,'^x')"])]
    #[TestWith(["Merge('shop', '^x')", 'Merge("shop", \'^x\')'])]
    #[TestWith(["Buffer('shop', 'x', 1, 10, 100, 1, 1, 1, 1)", 'Buffer(shop, x, 1, 10, 100, 1, 1, 1, 1)'])]
    #[TestWith([
        "Distributed('default', 'shop', 'x', cityHash64(`id`))",
        'Distributed(default, shop, x, cityHash64(id))',
    ])]
    #[TestWith(["Distributed('default', 'shop', 'x', `id`)", "Distributed('default', shop, x, id)"])]
    #[TestWith(['Join(`ANY`, `LEFT`, `id`)', 'Join(ANY, LEFT, id)'])]
    #[TestWith(["File('CSV')", 'File(CSV)'])]
    #[TestWith(["URL('http://a/x?a=(,', 'CSV')", "URL('http://a/x?a=(,', CSV)"])]
    #[TestWith([
        "Kafka('127.0.0.1:1', 'topic', 'group', 'JSONEachRow')",
        "Kafka('127.0.0.1:1', 'topic', 'group', 'JSONEachRow')",
    ])]
    public function test_the_form_of_the_arguments_of_an_engine_is_no_difference(string $source, string $target): void
    {
        $columns = [clickhouse_column('id', 'UInt64', comment: 'a')];

        static::assertSame(
            ["ALTER TABLE `shop`.`orders` COMMENT COLUMN `id` 'b'"],
            TableDiff::between(
                'shop',
                clickhouse_table('orders', $columns, clickhouse_table_options($source)),
                clickhouse_table(
                    'orders',
                    [clickhouse_column('id', 'UInt64', comment: 'b')],
                    clickhouse_table_options($target),
                ),
                new NoRenameStrategy(),
            )->statements,
        );
        static::assertSame(
            ["ALTER TABLE `shop`.`orders` COMMENT COLUMN `id` 'a'"],
            TableDiff::between(
                'shop',
                clickhouse_table(
                    'orders',
                    [clickhouse_column('id', 'UInt64', comment: 'b')],
                    clickhouse_table_options($target),
                ),
                clickhouse_table('orders', $columns, clickhouse_table_options($source)),
                new NoRenameStrategy(),
            )->statements,
        );
    }

    public function test_a_default_that_stops_using_a_column_that_the_same_diff_removes(): void
    {
        $id = clickhouse_column('id', 'UInt64');
        $diff = TableDiff::between(
            'shop',
            clickhouse_table('orders', [
                $id,
                clickhouse_column('a', 'UInt8'),
                clickhouse_column('v', 'UInt8', DefaultKind::DEFAULT, 'a'),
            ]),
            clickhouse_table('orders', [$id, clickhouse_column('v', 'UInt8', DefaultKind::DEFAULT, '1')]),
            new NoRenameStrategy(),
        );

        static::assertSame(
            [
                'ALTER TABLE `shop`.`orders` MATERIALIZE COLUMN `v` SETTINGS mutations_sync = 2',
                'ALTER TABLE `shop`.`orders` MODIFY COLUMN `v` UInt8 DEFAULT 1',
                'ALTER TABLE `shop`.`orders` DROP COLUMN `a`',
            ],
            $diff->statements,
        );
        static::assertSame(['a' => 'ALTER TABLE `shop`.`orders` DROP COLUMN `a`'], $diff->columnDrops);
        static::assertSame([], $diff->renamedColumns);
    }

    public function test_the_names_of_the_renamed_columns(): void
    {
        $diff = TableDiff::between(
            'shop',
            clickhouse_table('orders', [clickhouse_column('note', 'String')]),
            clickhouse_table('orders', [clickhouse_column('notes', 'String')]),
            new SimilarNameRenameStrategy(),
        );

        static::assertSame(['note'], $diff->renamedColumns);
        static::assertSame([], $diff->columnDrops);
    }

    #[TestWith(['by_v (SELECT v ORDER BY v)'])]
    #[TestWith(['by_v (SELECT * ORDER BY id)'])]
    public function test_another_type_of_a_column_that_an_unchanged_projection_uses(string $projection): void
    {
        $this->expectException(SchemaException::class);
        $this->expectExceptionMessageIs(
            'Column "shop.orders.v" is used by projection "by_v", so ClickHouse cannot change the type of it. Drop the projection, change the type of the column and add the projection again in an own migration.',
        );

        TableDiff::between(
            'shop',
            clickhouse_table(
                'orders',
                [clickhouse_column('v', 'UInt8')],
                clickhouse_table_options(projections: ['other (SELECT id)', $projection]),
            ),
            clickhouse_table(
                'orders',
                [clickhouse_column('v', 'UInt16')],
                clickhouse_table_options(projections: [$projection]),
            ),
            new NoRenameStrategy(),
        );
    }

    public function test_another_type_of_a_column_that_a_changed_projection_uses(): void
    {
        static::assertSame(
            [
                'ALTER TABLE `shop`.`orders` DROP PROJECTION by_v',
                'ALTER TABLE `shop`.`orders` MODIFY COLUMN `v` UInt16 SETTINGS mutations_sync = 2',
                'ALTER TABLE `shop`.`orders` ADD PROJECTION by_v (SELECT v ORDER BY id)',
                'ALTER TABLE `shop`.`orders` MATERIALIZE PROJECTION by_v SETTINGS mutations_sync = 2',
            ],
            TableDiff::between(
                'shop',
                clickhouse_table(
                    'orders',
                    [clickhouse_column('v', 'UInt8')],
                    clickhouse_table_options(projections: ['by_v (SELECT v ORDER BY v)']),
                ),
                clickhouse_table(
                    'orders',
                    [clickhouse_column('v', 'UInt16')],
                    clickhouse_table_options(projections: ['by_v (SELECT v ORDER BY id)']),
                ),
                new NoRenameStrategy(),
            )->statements,
        );
    }
}
