<?php

declare(strict_types=1);

namespace Flow\ClickHouse\Tests\Unit\Schema\Diff;

use Flow\ClickHouse\Exception\SchemaException;
use Flow\ClickHouse\Schema\Catalog;
use Flow\ClickHouse\Schema\Column;
use Flow\ClickHouse\Schema\Database;
use Flow\ClickHouse\Schema\Diff\NoRenameStrategy;
use Flow\ClickHouse\Schema\Diff\StrictRenameStrategy;
use Flow\ClickHouse\Tests\Context\ServerTextsContext;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\Attributes\TestWith;
use PHPUnit\Framework\TestCase;

use function array_filter;
use function count;
use function Flow\ClickHouse\DSL\clickhouse_catalog;
use function Flow\ClickHouse\DSL\clickhouse_catalog_comparator;
use function Flow\ClickHouse\DSL\clickhouse_column;
use function Flow\ClickHouse\DSL\clickhouse_database;
use function Flow\ClickHouse\DSL\clickhouse_materialized_view;
use function Flow\ClickHouse\DSL\clickhouse_sql_function;
use function Flow\ClickHouse\DSL\clickhouse_table;
use function Flow\ClickHouse\DSL\clickhouse_table_options;
use function Flow\ClickHouse\DSL\clickhouse_view;
use function in_array;
use function is_array;
use function str_starts_with;

final class CatalogComparatorTest extends TestCase
{
    /**
     * @return iterable<string, array{Database, Database, list<string>}>
     */
    public static function changes_without_a_server(): iterable
    {
        $orders = clickhouse_table('orders', [clickhouse_column('id', 'UInt64')]);
        $view = clickhouse_view('v', 'SELECT 1');
        $daily = clickhouse_materialized_view('daily', 'days', 'SELECT id FROM shop.orders');

        yield 'table added' => [
            clickhouse_database('shop'),
            clickhouse_database('shop', [$orders]),
            ['CREATE TABLE `shop`.`orders` (`id` UInt64) ENGINE = MergeTree ORDER BY tuple()'],
        ];
        yield 'view added' => [
            clickhouse_database('shop'),
            clickhouse_database('shop', [], [$view]),
            ['CREATE VIEW `shop`.`v` AS SELECT 1'],
        ];
        yield 'view removed' => [
            clickhouse_database('shop', [], [$view]),
            clickhouse_database('shop'),
            ['DROP VIEW `shop`.`v`'],
        ];
        yield 'materialized view added' => [
            clickhouse_database('shop'),
            clickhouse_database('shop', [], [], [$daily]),
            ['CREATE MATERIALIZED VIEW `shop`.`daily` TO `shop`.`days` AS SELECT id FROM shop.orders'],
        ];
        yield 'materialized view removed' => [
            clickhouse_database('shop', [], [], [$daily]),
            clickhouse_database('shop'),
            ['DROP VIEW `shop`.`daily`'],
        ];
        yield 'view to materialized view' => [
            clickhouse_database('shop', [], [clickhouse_view('daily', 'SELECT 1')]),
            clickhouse_database('shop', [], [], [$daily]),
            [
                'DROP VIEW `shop`.`daily`',
                'CREATE MATERIALIZED VIEW `shop`.`daily` TO `shop`.`days` AS SELECT id FROM shop.orders',
            ],
        ];
        yield 'materialized view to view' => [
            clickhouse_database('shop', [], [], [$daily]),
            clickhouse_database('shop', [], [clickhouse_view('daily', 'SELECT 1')]),
            ['DROP VIEW `shop`.`daily`', 'CREATE VIEW `shop`.`daily` AS SELECT 1'],
        ];
        yield 'target of a materialized view with its database' => [
            clickhouse_database(
                'shop',
                [],
                [],
                [
                    clickhouse_materialized_view('daily', 'shop.days', 'SELECT id FROM shop.orders'),
                ],
            ),
            clickhouse_database('shop', [], [], [$daily]),
            [],
        ];
    }

    /**
     * @param list<string> $statements
     */
    #[DataProvider('changes_without_a_server')]
    public function test_changes_without_a_server(Database $source, Database $target, array $statements): void
    {
        $context = new ServerTextsContext();

        static::assertSame(
            $statements,
            clickhouse_catalog_comparator($context->client())
                ->compare(clickhouse_catalog([$source]), clickhouse_catalog([$target]))
                ->generate(),
        );
        static::assertSame([], $context->transport->queries);
    }

    public function test_two_equal_catalogs(): void
    {
        $context = new ServerTextsContext();
        $catalog = clickhouse_catalog([clickhouse_database(
            'shop',
            [clickhouse_table('orders', [clickhouse_column('id', 'UInt64')])],
            [clickhouse_view('v', 'SELECT 1')],
            [clickhouse_materialized_view('daily', 'days', 'SELECT 1')],
        )], [clickhouse_sql_function('f', 'x -> x')]);

        static::assertTrue(clickhouse_catalog_comparator($context->client())->compare($catalog, $catalog)->isEmpty());
        static::assertSame([], $context->transport->queries);
    }

    public function test_functions(): void
    {
        $context = new ServerTextsContext();
        $context
            ->willWriteFunction('x -> x')
            ->willWriteFunction('x -> x')
            ->willWriteFunction('x -> x')
            ->willWriteFunction('x -> (x + 1)');

        static::assertSame(
            [
                'CREATE OR REPLACE FUNCTION `changed` AS x -> x + 1',
                'CREATE FUNCTION `added` AS x -> 1',
            ],
            clickhouse_catalog_comparator($context->client())
                ->compare(
                    clickhouse_catalog([], [
                        clickhouse_sql_function('same', 'x -> x'),
                        clickhouse_sql_function('changed', 'x -> x'),
                        clickhouse_sql_function('only_on_the_server', 'x -> x'),
                    ]),
                    clickhouse_catalog([], [
                        clickhouse_sql_function('same', 'x->x'),
                        clickhouse_sql_function('changed', 'x -> x + 1'),
                        clickhouse_sql_function('added', 'x -> 1'),
                    ]),
                )
                ->generate(),
        );
    }

    public function test_a_changed_view_and_a_changed_query_of_a_materialized_view(): void
    {
        $context = new ServerTextsContext();
        $context
            ->willWriteView('SELECT 1')
            ->willRefuse(47)
            ->willWriteView('SELECT 1')
            ->willWriteView('SELECT 2')
            ->willWriteView('SELECT 3')
            ->willWriteView('SELECT 3');

        static::assertSame(
            [
                'CREATE OR REPLACE VIEW `shop`.`v` AS SELECT new FROM a',
                'ALTER TABLE `shop`.`daily` MODIFY QUERY SELECT 2',
            ],
            clickhouse_catalog_comparator($context->client())
                ->compare(
                    clickhouse_catalog([clickhouse_database(
                        'shop',
                        [],
                        [clickhouse_view('v', 'SELECT 1')],
                        [
                            clickhouse_materialized_view('daily', 'days', 'SELECT 1'),
                            clickhouse_materialized_view('same', 'days', 'SELECT 3'),
                        ],
                    )]),
                    clickhouse_catalog([clickhouse_database(
                        'shop',
                        [],
                        [clickhouse_view('v', 'SELECT new FROM a')],
                        [
                            clickhouse_materialized_view('daily', 'days', 'SELECT 2'),
                            clickhouse_materialized_view('same', 'days', 'select 3'),
                        ],
                    )]),
                )
                ->generate(),
        );
        static::assertCount(6, array_filter($context->sentStatements(), static fn(string $sql): bool => str_starts_with(
            $sql,
            'CREATE VIEW',
        )));
    }

    public function test_another_target_of_a_materialized_view(): void
    {
        $this->expectException(SchemaException::class);
        $this->expectExceptionMessageIs(
            'Materialized view "shop.daily" cannot change its target table from shop.days to shop.weeks: rows that arrive between the DROP and the CREATE would be lost. Write the steps in an own migration.',
        );

        clickhouse_catalog_comparator(new ServerTextsContext()->client())
            ->compare(
                clickhouse_catalog([clickhouse_database(
                    'shop',
                    [],
                    [],
                    [
                        clickhouse_materialized_view('daily', 'days', 'SELECT 1'),
                    ],
                )]),
                clickhouse_catalog([clickhouse_database(
                    'shop',
                    [],
                    [],
                    [
                        clickhouse_materialized_view('daily', 'weeks', 'SELECT 1'),
                    ],
                )]),
            );
    }

    #[TestWith([true])]
    #[TestWith([false])]
    public function test_a_table_and_a_view_under_one_name(bool $isTableFirst): void
    {
        $table = clickhouse_catalog([clickhouse_database('shop', [
            clickhouse_table('orders', [clickhouse_column('id', 'UInt64')]),
        ])]);
        $view = clickhouse_catalog([clickhouse_database('shop', [], [clickhouse_view('orders', 'SELECT 1')])]);

        $this->expectException(SchemaException::class);
        $this->expectExceptionMessageIs(
            $isTableFirst
                ? '"shop.orders" is a table and cannot become a view in one step. Remove the table in one migration and add the view in the next one.'
                : '"shop.orders" is a view and cannot become a table in one step. Remove the view in one migration and add the table in the next one.',
        );

        clickhouse_catalog_comparator(new ServerTextsContext()->client())
            ->compare($isTableFirst ? $table : $view, $isTableFirst ? $view : $table);
    }

    public function test_a_renamed_table_in_the_form_of_the_server(): void
    {
        $context = new ServerTextsContext();
        $written = clickhouse_table('x', [clickhouse_column('id', 'UInt64', codec: 'Delta(8)')], database: 'shop');
        $context->willWriteTable($written)->willWriteTable($written);
        $context->transport->willStream([], []);

        static::assertSame(
            ['RENAME TABLE `shop`.`orders` TO `shop`.`order`'],
            clickhouse_catalog_comparator($context->client())
                ->compare(
                    clickhouse_catalog([clickhouse_database('shop', [
                        clickhouse_table('orders', [clickhouse_column('id', 'UInt64', codec: 'Delta(8)')]),
                    ])]),
                    clickhouse_catalog([clickhouse_database('shop', [
                        clickhouse_table('order', [clickhouse_column('id', 'UInt64', codec: 'Delta')]),
                    ])]),
                )
                ->generate(),
        );
        static::assertSame(17, count($context->transport->queries));
    }

    public function test_a_renamed_and_changed_table(): void
    {
        $id = clickhouse_column('id', 'UInt64');
        $day = clickhouse_column('day', 'Date');
        $old = clickhouse_table('orders', [$id, $day, clickhouse_column('n', 'UInt32')], database: 'shop');
        $new = clickhouse_table('order', [$id, $day, clickhouse_column('n', 'UInt64')], database: 'shop');
        $context = new ServerTextsContext();
        $context->willWriteTable($old)->willWriteTable($new);
        $context->transport->willStream([], []);

        static::assertSame(
            [
                'RENAME TABLE `shop`.`orders` TO `shop`.`order`',
                'ALTER TABLE `shop`.`order` MODIFY COLUMN `n` UInt64 SETTINGS mutations_sync = 2',
            ],
            clickhouse_catalog_comparator($context->client())
                ->compare(
                    clickhouse_catalog([clickhouse_database('shop', [$old])]),
                    clickhouse_catalog([clickhouse_database('shop', [$new])]),
                )
                ->generate(),
        );
    }

    public function test_a_refused_change_of_a_renamed_table(): void
    {
        $id = clickhouse_column('id', 'UInt64');
        $day = clickhouse_column('day', 'Date');
        $old = clickhouse_table('orders', [$id, $day, clickhouse_column('n', 'UInt64')], database: 'shop');
        $new = clickhouse_table('order', [$id, $day, clickhouse_column('n', 'UInt32')], database: 'shop');
        $context = new ServerTextsContext();
        $context->willWriteTable($old)->willWriteTable($new);
        $context->transport->willStream([], []);

        $this->expectException(SchemaException::class);
        $this->expectExceptionMessageIs(
            'Column "shop.order.n" cannot change from UInt64 to UInt32: a value can be outside the new range. The change could alter values or block the table. Add a new column and copy the values in an own migration. Flow takes "shop.order" for the renamed table "shop.orders". If this is a new table and not a rename, compare with new NoRenameStrategy().',
        );

        clickhouse_catalog_comparator($context->client())
            ->compare(
                clickhouse_catalog([clickhouse_database('shop', [$old])]),
                clickhouse_catalog([clickhouse_database('shop', [$new])]),
            );
    }

    /**
     * @return iterable<string, array{string, list<Column>, string, list<Column>}>
     */
    public static function tables_that_share_half_of_their_columns(): iterable
    {
        $id = clickhouse_column('id', 'UInt64');

        yield 'two different tables' => [
            'customers',
            [$id, clickhouse_column('name', 'String')],
            'events',
            [$id, clickhouse_column('day', 'Date')],
        ];
        yield 'one column gets a second one' => [
            'orders',
            [$id],
            'order',
            [$id, clickhouse_column('day', 'Date')],
        ];
    }

    /**
     * @param list<Column> $oldColumns
     * @param list<Column> $newColumns
     */
    #[DataProvider('tables_that_share_half_of_their_columns')]
    public function test_two_tables_with_few_equal_columns_are_no_rename(
        string $oldName,
        array $oldColumns,
        string $newName,
        array $newColumns,
    ): void {
        $context = new ServerTextsContext();
        $context->transport->willStream([], []);

        static::assertSame(
            [
                "CREATE TABLE `shop`.`{$newName}` (`id` UInt64, `day` Date) ENGINE = MergeTree ORDER BY tuple()",
                "DROP TABLE `shop`.`{$oldName}`",
            ],
            clickhouse_catalog_comparator($context->client())
                ->compare(
                    clickhouse_catalog([clickhouse_database('shop', [clickhouse_table($oldName, $oldColumns)])]),
                    clickhouse_catalog([clickhouse_database('shop', [clickhouse_table($newName, $newColumns)])]),
                )
                ->generate(),
        );
        static::assertCount(1, $context->transport->queries);
    }

    /**
     * @param list<string> $types of the columns of the old table, c0 to c3
     */
    #[TestWith([['UInt64', 'UInt64', 'UInt64', 'UInt8'], true])]
    #[TestWith([['UInt64', 'UInt64', 'UInt8', 'UInt8'], false])]
    #[TestWith([['UInt64', 'UInt64', 'UInt64'], true])]
    #[TestWith([['UInt64', 'UInt64'], false])]
    public function test_more_than_half_of_the_columns_of_the_larger_table_make_a_rename(
        array $types,
        bool $isRename,
    ): void {
        $columns = [];

        foreach ($types as $index => $type) {
            $columns[] = clickhouse_column('c' . $index, $type);
        }

        $old = clickhouse_table('orders', $columns, database: 'shop');
        $new = clickhouse_table(
            'order',
            [
                clickhouse_column('c0', 'UInt64'),
                clickhouse_column('c1', 'UInt64'),
                clickhouse_column('c2', 'UInt64'),
                clickhouse_column('c3', 'UInt64'),
            ],
            database: 'shop',
        );
        $context = new ServerTextsContext();

        if (count($types) === 4) {
            $context->willWriteTable($old)->willWriteTable($new);
            $context->transport->willStream([], []);
        } else {
            $context->transport->willStream([], []);
            $context->willWriteTable($old)->willWriteTable($new);
        }

        static::assertSame($isRename, in_array(
            'RENAME TABLE `shop`.`orders` TO `shop`.`order`',
            clickhouse_catalog_comparator($context->client())
                ->compare(
                    clickhouse_catalog([clickhouse_database('shop', [$old])]),
                    clickhouse_catalog([clickhouse_database('shop', [$new])]),
                )
                ->generate(),
            true,
        ));
    }

    public function test_a_renamed_table_whose_types_are_equal_only_in_the_form_of_the_server(): void
    {
        $id = clickhouse_column('id', 'Int64');
        $day = clickhouse_column('day', 'Date');
        $note = clickhouse_column('note', 'String');
        $context = new ServerTextsContext();
        $context
            ->willWriteTable(clickhouse_table('x', [$id, $day], database: 'shop'))
            ->willWriteTable(clickhouse_table('x', [$id, $day, $note], database: 'shop'));
        $context->transport->willStream([], []);

        static::assertSame(
            [
                'RENAME TABLE `shop`.`orders` TO `shop`.`order`',
                'ALTER TABLE `shop`.`order` ADD COLUMN `note` String AFTER `day`',
            ],
            clickhouse_catalog_comparator($context->client())
                ->compare(
                    clickhouse_catalog([clickhouse_database('shop', [clickhouse_table('orders', [$id, $day])])]),
                    clickhouse_catalog([clickhouse_database('shop', [
                        clickhouse_table('order', [clickhouse_column('id', 'BIGINT'), $day, $note]),
                    ])]),
                )
                ->generate(),
        );
    }

    public function test_equal_tables_are_a_rename_under_any_name(): void
    {
        $id = clickhouse_column('id', 'UInt64');
        $note = clickhouse_column('note', 'String');
        $context = new ServerTextsContext();
        $context->transport->willStream([], [])->willStream([], []);

        static::assertSame(
            ['RENAME TABLE `shop`.`aaa` TO `shop`.`yyy`', 'RENAME TABLE `shop`.`bbb` TO `shop`.`zzz`'],
            clickhouse_catalog_comparator($context->client())
                ->compare(
                    clickhouse_catalog([clickhouse_database('shop', [
                        clickhouse_table('aaa', [$id]),
                        clickhouse_table('bbb', [$note]),
                    ])]),
                    clickhouse_catalog([clickhouse_database('shop', [
                        clickhouse_table('yyy', [$id]),
                        clickhouse_table('zzz', [$note]),
                    ])]),
                )
                ->generate(),
        );
    }

    public function test_no_rename_strategy_compares_no_pair_on_the_server(): void
    {
        $context = new ServerTextsContext();
        $context->transport->willStream([], []);
        $id = clickhouse_column('id', 'UInt64');

        static::assertSame(
            [
                'CREATE TABLE `shop`.`order` (`id` UInt64) ENGINE = MergeTree ORDER BY tuple()',
                'DROP TABLE `shop`.`orders`',
            ],
            clickhouse_catalog_comparator($context->client(), new NoRenameStrategy())
                ->compare(
                    clickhouse_catalog([clickhouse_database('shop', [clickhouse_table('orders', [$id])])]),
                    clickhouse_catalog([clickhouse_database('shop', [clickhouse_table('order', [$id])])]),
                )
                ->generate(),
        );
        static::assertSame([], $context->sentStatements());
    }

    #[TestWith(['SELECT 1 FROM orders', false])]
    #[TestWith(['SELECT 2 FROM orders', false])]
    #[TestWith(['SELECT 1 FROM other', true])]
    #[TestWith([null, true])]
    public function test_a_dropped_table_under_a_view(?string $query, bool $isAccepted): void
    {
        $context = new ServerTextsContext();

        if ($query !== null && $query !== 'SELECT 1 FROM orders') {
            $context->willWriteView('SELECT 1 FROM orders')->willWriteView($query);
        }

        $context->transport->willStream([], []);

        if (!$isAccepted) {
            $this->expectException(SchemaException::class);
            $this->expectExceptionMessageIs(
                'Table "shop.orders" cannot be removed: the view "shop.v" reads from the table, and its next read could fail. Change or remove the view in the same target, or write the change in an own migration.',
            );
        }

        static::assertContains(
            'DROP TABLE `shop`.`orders`',
            clickhouse_catalog_comparator($context->client())
                ->compare(
                    clickhouse_catalog([clickhouse_database(
                        'shop',
                        [clickhouse_table('orders', [clickhouse_column('id', 'UInt64')])],
                        [clickhouse_view('v', 'SELECT 1 FROM orders')],
                    )]),
                    clickhouse_catalog([clickhouse_database(
                        'shop',
                        [],
                        $query === null ? [] : [clickhouse_view('v', $query)],
                    )]),
                )
                ->generate(),
        );
    }

    #[TestWith(['orders', 'SELECT 1 FROM a', false])]
    #[TestWith(['orders', 'SELECT 1 FROM orders', false])]
    #[TestWith(['days', 'SELECT 1 FROM a', true])]
    #[TestWith(['orders', null, true])]
    public function test_a_dropped_table_under_a_materialized_view(
        string $viewTarget,
        ?string $query,
        bool $isAccepted,
    ): void {
        $context = new ServerTextsContext();

        if ($query === 'SELECT 1 FROM a') {
            $context->willWriteView('SELECT 1 FROM orders')->willWriteView($query);
        }

        $context->transport->willStream([], [['database' => 'shop', 'name' => 'daily']]);

        if (!$isAccepted) {
            $this->expectException(SchemaException::class);
            $this->expectExceptionMessageIs(
                'Table "shop.orders" cannot be removed: the materialized view "shop.daily" uses the table, and its next INSERT could fail or lose rows. Change or remove the view in the same target, or write the change in an own migration.',
            );
        }

        static::assertContains(
            'DROP TABLE `shop`.`orders`',
            clickhouse_catalog_comparator($context->client())
                ->compare(
                    clickhouse_catalog([clickhouse_database(
                        'shop',
                        [clickhouse_table('orders', [clickhouse_column('id', 'UInt64')])],
                        [],
                        [clickhouse_materialized_view('daily', $viewTarget, 'SELECT 1 FROM orders')],
                    )]),
                    clickhouse_catalog([clickhouse_database(
                        'shop',
                        [],
                        [],
                        $query === null ? [] : [clickhouse_materialized_view('daily', $viewTarget, $query)],
                    )]),
                )
                ->generate(),
        );
    }

    public function test_a_dropped_database_under_a_view_of_another_database(): void
    {
        $context = new ServerTextsContext();
        $context->transport->willStream([], [['name' => 'rates']])->willStream([], []);
        $shop = clickhouse_database('shop', [], [clickhouse_view('v', 'SELECT 1 FROM archive.rates')]);

        $this->expectException(SchemaException::class);
        $this->expectExceptionMessageIsOrContains(
            'Table "archive.rates" cannot be removed: the view "shop.v" reads from the table',
        );

        clickhouse_catalog_comparator($context->client())
            ->compare(clickhouse_catalog([
                $shop,
                clickhouse_database('archive', [
                    clickhouse_table('rates', [clickhouse_column('id', 'UInt64')]),
                ]),
            ]), clickhouse_catalog([$shop]));
    }

    public function test_two_candidates_follow_the_rename_strategy(): void
    {
        $id = clickhouse_column('id', 'UInt64');
        $source = clickhouse_catalog([clickhouse_database('shop', [
            clickhouse_table('orders', [$id]),
            clickhouse_table('clients', [$id]),
        ])]);
        $target = clickhouse_catalog([clickhouse_database('shop', [clickhouse_table('orders2', [$id])])]);
        $context = new ServerTextsContext();
        $context->transport->willStream([], [])->willStream([], [])->willStream([], [])->willStream([], []);

        static::assertSame(
            [
                'CREATE TABLE `shop`.`orders2` (`id` UInt64) ENGINE = MergeTree ORDER BY tuple()',
                'DROP TABLE `shop`.`orders`',
                'DROP TABLE `shop`.`clients`',
            ],
            clickhouse_catalog_comparator($context->client(), new StrictRenameStrategy())
                ->compare($source, $target)
                ->generate(),
        );
        static::assertSame(
            ['RENAME TABLE `shop`.`orders` TO `shop`.`orders2`', 'DROP TABLE `shop`.`clients`'],
            clickhouse_catalog_comparator($context->client())->compare($source, $target)->generate(),
        );
    }

    public function test_a_renamed_table_under_a_materialized_view(): void
    {
        $id = clickhouse_column('id', 'UInt64');
        $context = new ServerTextsContext();
        $context->transport->willStream([], [['database' => 'shop', 'name' => 'daily']]);

        $this->expectException(SchemaException::class);
        $this->expectExceptionMessageIs(
            'Table "shop.orders" cannot be renamed to "orders2": the materialized view "shop.daily" uses the table by its name, and new rows would be lost. Write the rename and the new view in an own migration.',
        );

        clickhouse_catalog_comparator($context->client())
            ->compare(
                clickhouse_catalog([clickhouse_database('shop', [clickhouse_table('orders', [$id])])]),
                clickhouse_catalog([clickhouse_database('shop', [clickhouse_table('orders2', [$id])])]),
            );
    }

    #[TestWith(['SELECT 1 FROM orders', false])]
    #[TestWith(['SELECT 2 FROM orders', false])]
    #[TestWith(['SELECT 1 FROM orders2', true])]
    #[TestWith([null, true])]
    public function test_a_renamed_table_under_a_view(?string $query, bool $isAccepted): void
    {
        $id = clickhouse_column('id', 'UInt64');
        $context = new ServerTextsContext();

        if ($query !== null && $query !== 'SELECT 1 FROM orders') {
            $context->willWriteView('SELECT 1 FROM orders')->willWriteView($query);
        }

        $context->transport->willStream([], []);

        if (!$isAccepted) {
            $this->expectException(SchemaException::class);
            $this->expectExceptionMessageIs(
                'Table "shop.orders" cannot be renamed to "orders2": the view "shop.v" uses the table by its name, and its next read would fail. Write the rename and the new view in an own migration.',
            );
        }

        static::assertContains(
            'RENAME TABLE `shop`.`orders` TO `shop`.`orders2`',
            clickhouse_catalog_comparator($context->client())
                ->compare(
                    clickhouse_catalog([clickhouse_database(
                        'shop',
                        [clickhouse_table('orders', [$id])],
                        [clickhouse_view('v', 'SELECT 1 FROM orders')],
                    )]),
                    clickhouse_catalog([clickhouse_database(
                        'shop',
                        [clickhouse_table('orders2', [$id])],
                        $query === null ? [] : [clickhouse_view('v', $query)],
                    )]),
                )
                ->generate(),
        );
    }

    /**
     * @return iterable<string, array{0: ?string, 1: list<string>|string}>
     */
    public static function column_drops_under_a_view(): iterable
    {
        $drop = 'ALTER TABLE `shop`.`orders` DROP COLUMN `total`';
        $refused = 'Column "shop.orders.total" cannot be removed: the view "shop.v" reads from the table, and its next read could fail. Change the view in the same target so that it does not use the column, or write the change in an own migration.';

        yield 'unchanged' => ['SELECT total FROM orders', $refused];
        yield 'changed, with the column' => ['SELECT total + 1 FROM orders', $refused];
        yield 'changed, with *' => ['SELECT * FROM orders', $refused];
        yield 'changed' => [
            'SELECT id FROM orders',
            ['CREATE OR REPLACE VIEW `shop`.`v` AS SELECT id FROM orders', $drop],
        ];
        yield 'removed' => [null, ['DROP VIEW `shop`.`v`', $drop]];
    }

    /**
     * @param list<string>|string $expected statements or the text of the refusal
     */
    #[DataProvider('column_drops_under_a_view')]
    public function test_a_column_drop_under_a_view(?string $query, array|string $expected): void
    {
        $id = clickhouse_column('id', 'UInt64');
        $old = clickhouse_table('orders', [$id, clickhouse_column('total', 'UInt64')], database: 'shop');
        $new = clickhouse_table('orders', [$id], database: 'shop');
        $context = new ServerTextsContext();

        if ($query !== null && $query !== 'SELECT total FROM orders') {
            $context->willWriteView('SELECT total FROM orders')->willWriteView($query);
        }

        $context->willWriteTable($old)->willWriteTable($new);
        $context->transport->willStream([], []);

        if (!is_array($expected)) {
            $this->expectException(SchemaException::class);
            $this->expectExceptionMessageIs($expected);
        }

        static::assertSame(
            $expected,
            clickhouse_catalog_comparator($context->client())
                ->compare(
                    clickhouse_catalog([clickhouse_database(
                        'shop',
                        [$old],
                        [clickhouse_view('v', 'SELECT total FROM orders')],
                    )]),
                    clickhouse_catalog([clickhouse_database(
                        'shop',
                        [$new],
                        $query === null ? [] : [clickhouse_view('v', $query)],
                    )]),
                )
                ->generate(),
        );
    }

    #[TestWith(['SELECT total FROM orders', false])]
    #[TestWith(['SELECT id FROM orders', true])]
    #[TestWith([null, true])]
    public function test_a_column_drop_under_a_materialized_view(?string $query, bool $isAccepted): void
    {
        $id = clickhouse_column('id', 'UInt64');
        $old = clickhouse_table('orders', [$id, clickhouse_column('total', 'UInt64')], database: 'shop');
        $new = clickhouse_table('orders', [$id], database: 'shop');
        $context = new ServerTextsContext();

        if ($query === 'SELECT id FROM orders') {
            $context->willWriteView('SELECT total FROM orders')->willWriteView($query);
        }

        $context->willWriteTable($old)->willWriteTable($new);
        $context->transport->willStream([], [['database' => 'shop', 'name' => 'daily']]);

        if (!$isAccepted) {
            $this->expectException(SchemaException::class);
            $this->expectExceptionMessageIs(
                'Column "shop.orders.total" cannot be removed: the materialized view "shop.daily" uses the table, and its next INSERT could fail or lose rows. Change the view in the same target so that it does not use the column, or write the change in an own migration.',
            );
        }

        static::assertSame(
            [
                $query === null
                    ? 'DROP VIEW `shop`.`daily`'
                    : 'ALTER TABLE `shop`.`daily` MODIFY QUERY SELECT id FROM orders',
                'ALTER TABLE `shop`.`orders` DROP COLUMN `total`',
            ],
            clickhouse_catalog_comparator($context->client())
                ->compare(
                    clickhouse_catalog([clickhouse_database(
                        'shop',
                        [$old],
                        [],
                        [
                            clickhouse_materialized_view('daily', 'days', 'SELECT total FROM orders'),
                        ],
                    )]),
                    clickhouse_catalog([clickhouse_database(
                        'shop',
                        [$new],
                        [],
                        $query === null ? [] : [clickhouse_materialized_view('daily', 'days', $query)],
                    )]),
                )
                ->generate(),
        );
    }

    public function test_a_column_drop_under_a_materialized_view_that_the_catalog_does_not_show(): void
    {
        $id = clickhouse_column('id', 'UInt64');
        $old = clickhouse_table('orders', [$id, clickhouse_column('total', 'UInt64')], database: 'shop');
        $new = clickhouse_table('orders', [$id], database: 'shop');
        $context = new ServerTextsContext();
        $context->willWriteTable($old)->willWriteTable($new);
        $context->transport->willStream([], [['database' => 'other', 'name' => 'copy']]);

        $this->expectException(SchemaException::class);
        $this->expectExceptionMessageIsOrContains('the materialized view "other.copy" uses the table');

        clickhouse_catalog_comparator($context->client())
            ->compare(
                clickhouse_catalog([clickhouse_database('shop', [$old])]),
                clickhouse_catalog([clickhouse_database('shop', [$new])]),
            );
    }

    public function test_a_renamed_column_under_a_materialized_view_that_the_target_removes(): void
    {
        $old = clickhouse_table('orders', [clickhouse_column('note', 'String')], database: 'shop');
        $new = clickhouse_table('orders', [clickhouse_column('notes', 'String')], database: 'shop');
        $context = new ServerTextsContext();
        $context->willWriteTable($old)->willWriteTable($new);
        $context->transport->willStream([], [['database' => 'shop', 'name' => 'daily']]);

        $this->expectException(SchemaException::class);
        $this->expectExceptionMessageIs(
            'Column "shop.orders.note" cannot be renamed: the materialized view "shop.daily" uses the table, and its next INSERT could fail or lose rows. Write the change in an own migration.',
        );

        clickhouse_catalog_comparator($context->client())
            ->compare(
                clickhouse_catalog([clickhouse_database(
                    'shop',
                    [$old],
                    [],
                    [
                        clickhouse_materialized_view('daily', 'days', 'SELECT note FROM orders'),
                    ],
                )]),
                clickhouse_catalog([clickhouse_database('shop', [$new])]),
            );
    }

    #[TestWith(['SELECT note FROM orders'])]
    #[TestWith(['SELECT upper(note) FROM orders'])]
    public function test_a_renamed_column_under_a_view_that_uses_the_old_name(string $query): void
    {
        $old = clickhouse_table('orders', [clickhouse_column('note', 'String')], database: 'shop');
        $new = clickhouse_table('orders', [clickhouse_column('notes', 'String')], database: 'shop');
        $context = new ServerTextsContext();

        if ($query !== 'SELECT note FROM orders') {
            $context->willWriteView('SELECT note FROM orders')->willWriteView($query);
        }

        $context->willWriteTable($old)->willWriteTable($new);
        $context->transport->willStream([], []);

        $this->expectException(SchemaException::class);
        $this->expectExceptionMessageIs(
            'Column "shop.orders.note" cannot be renamed: the view "shop.v" reads from the table, and its next read could fail. Change the view in the same target so that it does not use the column, or write the change in an own migration.',
        );

        clickhouse_catalog_comparator($context->client())
            ->compare(
                clickhouse_catalog([clickhouse_database(
                    'shop',
                    [$old],
                    [clickhouse_view('v', 'SELECT note FROM orders')],
                )]),
                clickhouse_catalog([clickhouse_database('shop', [$new], [clickhouse_view('v', $query)])]),
            );
    }

    public function test_a_renamed_column_under_a_view_that_uses_the_new_name(): void
    {
        $old = clickhouse_table('orders', [clickhouse_column('note', 'String')], database: 'shop');
        $new = clickhouse_table('orders', [clickhouse_column('notes', 'String')], database: 'shop');
        $context = new ServerTextsContext();
        $context->willWriteView('SELECT note FROM orders')->willRefuse(47)->willWriteTable($old)->willWriteTable($new);
        $context->transport->willStream([], []);

        static::assertSame(
            [
                'ALTER TABLE `shop`.`orders` RENAME COLUMN `note` TO `notes`',
                'CREATE OR REPLACE VIEW `shop`.`v` AS SELECT notes FROM orders',
            ],
            clickhouse_catalog_comparator($context->client())
                ->compare(
                    clickhouse_catalog([clickhouse_database(
                        'shop',
                        [$old],
                        [clickhouse_view('v', 'SELECT note FROM orders')],
                    )]),
                    clickhouse_catalog([clickhouse_database(
                        'shop',
                        [$new],
                        [clickhouse_view('v', 'SELECT notes FROM orders')],
                    )]),
                )
                ->generate(),
        );
    }

    public function test_an_unchanged_view_whose_table_gets_a_column(): void
    {
        $id = clickhouse_column('id', 'UInt64');
        $old = clickhouse_table('orders', [$id], database: 'shop');
        $new = clickhouse_table('orders', [$id, clickhouse_column('total', 'UInt64')], database: 'shop');
        $views = [clickhouse_view('v', 'SELECT * FROM orders')];
        $context = new ServerTextsContext();
        $context->willWriteTable($old)->willWriteTable($new);

        static::assertSame(
            ['ALTER TABLE `shop`.`orders` ADD COLUMN `total` UInt64 AFTER `id`'],
            clickhouse_catalog_comparator($context->client())
                ->compare(
                    clickhouse_catalog([clickhouse_database('shop', [$old], $views)]),
                    clickhouse_catalog([clickhouse_database('shop', [$new], $views)]),
                )
                ->generate(),
        );
    }

    public function test_a_view_that_uses_a_new_column_is_written_after_the_table(): void
    {
        $id = clickhouse_column('id', 'UInt64');
        $old = clickhouse_table('orders', [$id], database: 'shop');
        $new = clickhouse_table('orders', [$id, clickhouse_column('total', 'UInt64')], database: 'shop');
        $same = clickhouse_view('same', 'SELECT id FROM orders');
        $context = new ServerTextsContext();
        $context
            ->willWriteView('SELECT id FROM orders')
            ->willRefuse(47, 'Unknown identifier `total`')
            ->willWriteTable($old)
            ->willWriteTable($new);

        static::assertSame(
            [
                'ALTER TABLE `shop`.`orders` ADD COLUMN `total` UInt64 AFTER `id`',
                'CREATE OR REPLACE VIEW `shop`.`v` AS SELECT id, total FROM orders',
            ],
            clickhouse_catalog_comparator($context->client())
                ->compare(
                    clickhouse_catalog([clickhouse_database(
                        'shop',
                        [$old],
                        [$same, clickhouse_view('v', 'SELECT id FROM orders')],
                    )]),
                    clickhouse_catalog([clickhouse_database(
                        'shop',
                        [$new],
                        [$same, clickhouse_view('v', 'SELECT id, total FROM orders')],
                    )]),
                )
                ->generate(),
        );
    }

    public function test_two_changed_replicated_tables_read_the_engines_of_the_databases_once(): void
    {
        $id = clickhouse_column('id', 'UInt64');
        $day = clickhouse_column('day', 'Date');
        $options = clickhouse_table_options(engine: "ReplicatedMergeTree('/p', 'r')");
        $context = new ServerTextsContext();
        $context->willWriteTable(clickhouse_table('a', [$id]))->willWriteTable(clickhouse_table('a', [$id, $day]));
        $context->transport->willStream([], [['name' => 'shop', 'engine' => 'Atomic']]);
        $context->willWriteTable(clickhouse_table('b', [$id]))->willWriteTable(clickhouse_table('b', [$id, $day]));

        static::assertSame(
            [
                'ALTER TABLE `shop`.`a` ADD COLUMN `day` Date AFTER `id` SETTINGS alter_sync = 2',
                'ALTER TABLE `shop`.`b` ADD COLUMN `day` Date AFTER `id` SETTINGS alter_sync = 2',
            ],
            clickhouse_catalog_comparator($context->client())
                ->compare(
                    clickhouse_catalog([clickhouse_database('shop', [
                        clickhouse_table('a', [$id], $options),
                        clickhouse_table('b', [$id], $options),
                    ])]),
                    clickhouse_catalog([clickhouse_database('shop', [
                        clickhouse_table('a', [$id, $day], $options),
                        clickhouse_table('b', [$id, $day], $options),
                    ])]),
                )
                ->generate(),
        );
        static::assertCount(1, array_filter(
            $context->transport->queries,
            static fn(array $query): bool => $query['sql'] === 'SELECT name, engine FROM system.databases',
        ));
    }

    public function test_two_equal_replicated_tables_need_no_server(): void
    {
        $context = new ServerTextsContext();
        $catalog = clickhouse_catalog([clickhouse_database('shop', [clickhouse_table(
            'orders',
            [clickhouse_column('id', 'UInt64')],
            clickhouse_table_options(engine: 'ReplicatedMergeTree'),
        )])]);

        static::assertTrue(clickhouse_catalog_comparator($context->client())->compare($catalog, $catalog)->isEmpty());
        static::assertSame([], $context->transport->queries);
    }

    #[TestWith(['replicated_db'])]
    #[TestWith(['atomic_db'])]
    public function test_a_setting_of_a_replicated_table_needs_a_replicated_database(string $changed): void
    {
        $id = clickhouse_column('id', 'UInt64');
        $engine = "ReplicatedMergeTree('/p', 'r')";
        $old = clickhouse_table('orders', [$id], clickhouse_table_options(engine: $engine));
        $new = clickhouse_table('orders', [$id], clickhouse_table_options(engine: $engine, settings: ['a' => 1]));
        $context = new ServerTextsContext();
        $context
            ->willWriteTable(clickhouse_table('orders', [$id]))
            ->willWriteTable(clickhouse_table('orders', [$id], clickhouse_table_options(settings: ['a' => 1])));
        $context->transport->willStream([], [
            ['name' => 'atomic_db', 'engine' => 'Atomic'],
            ['name' => 'replicated_db', 'engine' => 'Replicated'],
        ]);

        if ($changed === 'atomic_db') {
            $this->expectException(SchemaException::class);
            $this->expectExceptionMessageIs(
                'Table "atomic_db.orders" is replicated, and ClickHouse keeps MODIFY SETTING on one replica only. Run it with ON CLUSTER in an own migration.',
            );
        }

        static::assertSame(
            ['ALTER TABLE `replicated_db`.`orders` MODIFY SETTING a = 1 SETTINGS alter_sync = 2'],
            clickhouse_catalog_comparator($context->client())
                ->compare(
                    clickhouse_catalog([
                        clickhouse_database('atomic_db', [$old]),
                        clickhouse_database('replicated_db', [$old]),
                    ]),
                    clickhouse_catalog([
                        clickhouse_database('atomic_db', [$changed === 'atomic_db' ? $new : $old]),
                        clickhouse_database('replicated_db', [$changed === 'replicated_db' ? $new : $old]),
                    ]),
                )
                ->generate(),
        );
    }

    #[TestWith(['shop.rates'])]
    #[TestWith(['rate'])]
    public function test_an_unmanaged_name(string $name): void
    {
        $source = new Catalog([clickhouse_database('shop')], [], [$name]);
        $comparator = clickhouse_catalog_comparator(new ServerTextsContext()->client());

        static::assertTrue($comparator->compare($source, clickhouse_catalog([clickhouse_database('shop')]))->isEmpty());

        $this->expectException(SchemaException::class);
        $this->expectExceptionMessageIs(
            '"'
            . $name
            . '" is in the target catalog, but the server has an object with this name that Flow cannot describe. Remove it from the target, or drop the object on the server in an own migration.',
        );

        $comparator->compare($source, clickhouse_catalog([clickhouse_database('shop', [clickhouse_table('rates', [clickhouse_column(
            'id',
            'UInt64',
        )])])], [clickhouse_sql_function('rate', 'x -> x')]));
    }

    public function test_a_database_only_in_the_source(): void
    {
        $context = new ServerTextsContext();
        $context->transport->willStream([], [['name' => 'orders'], ['name' => 'v']])->willStream([], []);
        $source = clickhouse_catalog([clickhouse_database(
            'archive',
            [clickhouse_table('orders', [clickhouse_column('id', 'UInt64')])],
            [clickhouse_view('v', 'SELECT 1')],
        )]);

        static::assertSame(
            ['DROP DATABASE `archive`'],
            clickhouse_catalog_comparator($context->client())->compare($source, clickhouse_catalog([]))->generate(),
        );

        $context->transport->willStream([], [
            ['name' => 'flow_migrations'],
            ['name' => 'orders'],
            ['name' => 'rates'],
        ]);

        $this->expectException(SchemaException::class);
        $this->expectExceptionMessageIs(
            'Database "archive" is not in the target catalog, but it has objects that the source catalog does not show: flow_migrations, rates. DROP DATABASE would drop them too. Add the database to the target, or drop it in an own migration.',
        );

        clickhouse_catalog_comparator($context->client())->compare($source, clickhouse_catalog([]));
    }

    #[TestWith([10, 't0, t1, t2, t3, t4, t5, t6, t7, t8, t9'])]
    #[TestWith([12, 't0, t1, t2, t3, t4, t5, t6, t7, t8, t9 and 2 more'])]
    public function test_a_database_with_many_hidden_objects(int $count, string $objects): void
    {
        $context = new ServerTextsContext();
        $context->transport->willStream(
            [],
            array_map(static fn(int $number): array => ['name' => 't' . $number], range(0, $count - 1)),
        );

        $this->expectException(SchemaException::class);
        $this->expectExceptionMessageIsOrContains('does not show: ' . $objects . '. DROP DATABASE');

        clickhouse_catalog_comparator($context->client())
            ->compare(clickhouse_catalog([clickhouse_database('archive')]), clickhouse_catalog([]));
    }

    public function test_the_order_of_all_statements_and_if_exists(): void
    {
        $id = clickhouse_column('id', 'UInt64');
        $orders = clickhouse_table('orders', [$id, clickhouse_column('total', 'UInt64')], database: 'shop');
        $newOrders = clickhouse_table('orders', [$id, clickhouse_column('day', 'Date')], database: 'shop');
        $source = clickhouse_catalog([
            clickhouse_database(
                'shop',
                [
                    $orders,
                    clickhouse_table('client', [clickhouse_column('name', 'String')]),
                    clickhouse_table('old', [clickhouse_column('x', 'UInt8')]),
                ],
                [clickhouse_view('v', 'SELECT total FROM orders'), clickhouse_view('gone', 'SELECT 1')],
            ),
            clickhouse_database('archive'),
        ], [clickhouse_sql_function('gone', 'x -> x')]);
        $target = clickhouse_catalog([
            clickhouse_database('new', [clickhouse_table('t', [$id])]),
            clickhouse_database(
                'shop',
                [$newOrders, clickhouse_table('clients', [clickhouse_column('name', 'String')])],
                [clickhouse_view('v', 'SELECT id FROM orders'), clickhouse_view('added', 'SELECT 1')],
                [clickhouse_materialized_view('daily', 'days', 'SELECT 1')],
            ),
        ], [clickhouse_sql_function('f', 'x -> x')]);
        $statements = static fn(string $drop): array => [
            'CREATE DATABASE `new`',
            'CREATE FUNCTION `f` AS x -> x',
            "DROP VIEW {$drop}`shop`.`gone`",
            'RENAME TABLE `shop`.`client` TO `shop`.`clients`',
            'CREATE TABLE `new`.`t` (`id` UInt64) ENGINE = MergeTree ORDER BY tuple()',
            'ALTER TABLE `shop`.`orders` ADD COLUMN `day` Date AFTER `id`',
            'CREATE OR REPLACE VIEW `shop`.`v` AS SELECT id FROM orders',
            'CREATE VIEW `shop`.`added` AS SELECT 1',
            'CREATE MATERIALIZED VIEW `shop`.`daily` TO `shop`.`days` AS SELECT 1',
            "ALTER TABLE `shop`.`orders` DROP COLUMN {$drop}`total`",
            "DROP TABLE {$drop}`shop`.`old`",
            "DROP DATABASE {$drop}`archive`",
        ];

        foreach ([[false, ''], [true, 'IF EXISTS ']] as [$dropIfExists, $drop]) {
            $context = new ServerTextsContext();
            $context->willWriteView('SELECT total FROM orders')->willWriteView('SELECT id FROM orders');
            $context->transport->willStream([], []);
            $context->willWriteTable($orders)->willWriteTable($newOrders);
            $context->transport->willStream([], [])->willStream([], [])->willStream([], []);

            static::assertSame(
                $statements($drop),
                clickhouse_catalog_comparator($context->client())->compare($source, $target, $dropIfExists)->generate(),
            );
        }
    }
}
