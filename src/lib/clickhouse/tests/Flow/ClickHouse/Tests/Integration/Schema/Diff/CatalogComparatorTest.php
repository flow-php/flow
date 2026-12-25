<?php

declare(strict_types=1);

namespace Flow\ClickHouse\Tests\Integration\Schema\Diff;

use Flow\ClickHouse\Exception\SchemaException;
use Flow\ClickHouse\Schema\Catalog;
use Flow\ClickHouse\Schema\DefaultKind;
use Flow\ClickHouse\Tests\Integration\ClickHouseTestCase;
use Flow\ClickHouse\Tests\Mother\TableMother;
use PHPUnit\Framework\Attributes\TestWith;

use function Flow\ClickHouse\DSL\clickhouse_catalog;
use function Flow\ClickHouse\DSL\clickhouse_catalog_comparator;
use function Flow\ClickHouse\DSL\clickhouse_client;
use function Flow\ClickHouse\DSL\clickhouse_client_catalog_provider;
use function Flow\ClickHouse\DSL\clickhouse_column;
use function Flow\ClickHouse\DSL\clickhouse_database;
use function Flow\ClickHouse\DSL\clickhouse_materialized_view;
use function Flow\ClickHouse\DSL\clickhouse_sql_function;
use function Flow\ClickHouse\DSL\clickhouse_table;
use function Flow\ClickHouse\DSL\clickhouse_table_options;
use function Flow\ClickHouse\DSL\clickhouse_view;
use function implode;
use function sprintf;

final class CatalogComparatorTest extends ClickHouseTestCase
{
    private const string DATABASE = 'flow_catalog_diff_test';

    private const string OTHER_DATABASE = 'flow_catalog_diff_test_other';

    protected function setUp(): void
    {
        parent::setUp();

        $this->cleanUp();
        $this->transport->execute('CREATE DATABASE ' . self::DATABASE);
    }

    protected function tearDown(): void
    {
        $left = clickhouse_client($this->transport)
            ->fetchAll(
                "SELECT name FROM system.tables WHERE startsWith(database, {database:String}) AND startsWith(name, 'flow_diff_') UNION ALL SELECT name FROM system.functions WHERE startsWith(name, 'flow_diff_')",
                [
                    'database' => self::DATABASE,
                ],
            );
        $this->cleanUp();

        static::assertSame([], $left);
    }

    public function cleanUp(): void
    {
        $this->transport->execute('DROP DATABASE IF EXISTS ' . self::DATABASE . ' SYNC');
        $this->transport->execute('DROP DATABASE IF EXISTS ' . self::OTHER_DATABASE . ' SYNC');
        $this->transport->execute('DROP FUNCTION IF EXISTS flow_catalog_diff_test_f');
    }

    /**
     * @param list<string> $databases of the source
     *
     * @return list<string>
     */
    public function migrate(Catalog $target, array $databases = [self::DATABASE]): array
    {
        $client = clickhouse_client($this->transport);
        $comparator = clickhouse_catalog_comparator($client);
        $statements = $comparator->compare($this->read($databases), $target)->generate();

        foreach ($statements as $statement) {
            $client->execute($statement);
        }

        static::assertSame([], $comparator->compare($this->read($target->names()), $target)->generate());

        return $statements;
    }

    /**
     * @param list<string> $databases
     */
    public function read(array $databases): Catalog
    {
        return clickhouse_client_catalog_provider(clickhouse_client($this->transport), $databases)->get();
    }

    public function test_a_table_of_the_developer_whose_name_starts_like_those_of_the_comparator(): void
    {
        $this->transport->execute(
            'CREATE TABLE ' . self::DATABASE . '.flow_diff_orders (id UInt64) ENGINE = MergeTree ORDER BY id',
        );

        try {
            static::assertSame(['flow_diff_orders'], $this->read([self::DATABASE])->get(self::DATABASE)->tableNames());

            $this->expectException(SchemaException::class);
            $this->expectExceptionMessageIsOrContains(
                'it has objects that the source catalog does not show: flow_diff_orders.',
            );

            clickhouse_catalog_comparator(clickhouse_client($this->transport))
                ->compare(clickhouse_catalog([clickhouse_database(self::DATABASE)]), clickhouse_catalog([]));
        } finally {
            $this->transport->execute('DROP TABLE ' . self::DATABASE . '.flow_diff_orders SYNC');
        }
    }

    public function test_the_full_table_and_the_definition_that_created_it(): void
    {
        $table = TableMother::full('full', self::DATABASE);
        $this->transport->execute($table->toSql());
        $comparator = clickhouse_catalog_comparator(clickhouse_client($this->transport));
        $source = $this->read([self::DATABASE]);

        static::assertTrue(
            $comparator
                ->compare($source, clickhouse_catalog([clickhouse_database(self::DATABASE, [$table])]))
                ->isEmpty(),
        );

        $columns = [];

        foreach ($table->columns as $column) {
            $columns[] = $column->name === 'created'
                ? clickhouse_column('created', "DateTime64(3, 'UTC')", codec: 'Delta, ZSTD')
                : $column;
        }

        static::assertTrue(
            $comparator
                ->compare($source, clickhouse_catalog([clickhouse_database(self::DATABASE, [
                    clickhouse_table('full', $columns, $table->options),
                ])]))
                ->isEmpty(),
        );
    }

    #[TestWith(['id'])]
    #[TestWith(['(id)'])]
    public function test_brackets_around_a_key_and_after_an_engine_are_no_difference(string $key): void
    {
        $this->transport->execute(
            'CREATE TABLE ' . self::DATABASE . ".t (id UInt64) ENGINE = MergeTree() ORDER BY {$key}",
        );

        static::assertSame(
            [],
            $this->migrate(clickhouse_catalog([clickhouse_database(self::DATABASE, [
                clickhouse_table(
                    't',
                    [clickhouse_column('id', 'UInt64')],
                    clickhouse_table_options('MergeTree()', [$key]),
                ),
            ])])),
        );
    }

    public function test_one_diff_with_every_kind_of_statement(): void
    {
        $client = clickhouse_client($this->transport);
        $id = clickhouse_column('id', 'UInt64');
        $day = clickhouse_column('day', 'Date');
        $name = clickhouse_column('name', 'String');
        $byId = clickhouse_table_options(orderBy: ['id']);
        $days = clickhouse_table('days', [$id], $byId);
        $orders = self::DATABASE . '.orders';

        $this->migrate(clickhouse_catalog([
            clickhouse_database(
                self::DATABASE,
                [
                    clickhouse_table(
                        'orders',
                        [
                            $id,
                            $day,
                            clickhouse_column('note', 'String'),
                            clickhouse_column('price', 'UInt32'),
                            clickhouse_column('v', 'UInt8', DefaultKind::DEFAULT, '1'),
                            clickhouse_column('gone', 'String'),
                            clickhouse_column('ref', 'String', comment: 'old'),
                        ],
                        clickhouse_table_options(
                            orderBy: ['id'],
                            ttl: 'day + toIntervalYear(100)',
                            settings: ['max_parts_in_total' => 1000],
                            indexes: ['i ref TYPE minmax GRANULARITY 1'],
                            checks: ['c CHECK id > 0'],
                            projections: ['p (SELECT id ORDER BY day)'],
                            comment: 'old',
                        ),
                    ),
                    $days,
                    clickhouse_table('client', [$id, $name], $byId),
                    clickhouse_table('old', [clickhouse_column('x', 'UInt8')]),
                ],
                [
                    clickhouse_view('v', "SELECT id, note, gone FROM {$orders}"),
                    clickhouse_view('v_gone', 'SELECT 1'),
                ],
                [clickhouse_materialized_view('m_gone', 'days', 'SELECT id FROM ' . self::DATABASE . '.old2')],
            ),
        ], [clickhouse_sql_function('flow_catalog_diff_test_f', 'x -> x')])->merge(clickhouse_catalog([
            clickhouse_database(self::DATABASE, [clickhouse_table('old2', [$id], $byId)]),
        ])));
        $client->execute(
            "INSERT INTO {$orders} (id, day, note, price, gone) SELECT number + 1, '2026-01-01', 'n', number, 'g' FROM numbers(5)",
        );
        $client->execute('INSERT INTO ' . self::DATABASE . ".client VALUES (1, 'a')");
        $rows =
            'SELECT toString(id) AS id, day, %s AS note, toString(price) AS price, v, ref FROM '
            . $orders
            . ' ORDER BY id';
        $before = $client->fetchAll(sprintf($rows, 'note'));

        $text = implode(
            "\n",
            $this->migrate(clickhouse_catalog([
                clickhouse_database(
                    self::DATABASE,
                    [
                        clickhouse_table(
                            'orders',
                            [
                                $id,
                                $day,
                                clickhouse_column('notes', 'String'),
                                clickhouse_column('price', 'UInt64'),
                                clickhouse_column('v', 'UInt8', DefaultKind::DEFAULT, '2'),
                                clickhouse_column('tax', 'UInt64', DefaultKind::DEFAULT, 'price * 2'),
                                clickhouse_column('ref', 'String', comment: 'new'),
                            ],
                            clickhouse_table_options(
                                orderBy: ['id'],
                                sampleBy: 'id',
                                ttl: 'day + toIntervalYear(110)',
                                settings: ['max_suspicious_broken_parts' => 7],
                                indexes: ['j ref TYPE minmax GRANULARITY 1'],
                                checks: ['c2 CHECK id > 0'],
                                projections: ['q (SELECT * ORDER BY day)'],
                                comment: 'new',
                            ),
                        ),
                        $days,
                        clickhouse_table('clients', [$id, $name, $day], $byId),
                        clickhouse_table('added', [$id], $byId),
                        clickhouse_table('old2', [$id], $byId),
                    ],
                    [
                        clickhouse_view('v', "SELECT id, notes FROM {$orders}"),
                        clickhouse_view('v_new', "SELECT id, tax FROM {$orders}"),
                    ],
                    [
                        clickhouse_materialized_view('m_new', 'days', 'SELECT id FROM ' . self::DATABASE . '.added'),
                    ],
                ),
            ], [clickhouse_sql_function('flow_catalog_diff_test_f', 'x -> x + 1')])),
        );

        foreach ([
            'CREATE OR REPLACE FUNCTION ',
            'DROP VIEW ',
            'RENAME TABLE ',
            'CREATE TABLE ',
            'CREATE OR REPLACE VIEW ',
            'CREATE VIEW ',
            'CREATE MATERIALIZED VIEW ',
            'DROP TABLE ',
            ' RENAME COLUMN ',
            ' DROP INDEX ',
            ' DROP CONSTRAINT ',
            ' DROP PROJECTION ',
            ' ADD COLUMN ',
            ' MATERIALIZE COLUMN ',
            ' MODIFY COLUMN ',
            ' COMMENT COLUMN ',
            ' DROP COLUMN ',
            ' ADD INDEX ',
            ' MATERIALIZE INDEX ',
            ' ADD CONSTRAINT ',
            ' ADD PROJECTION ',
            ' MATERIALIZE PROJECTION ',
            ' MODIFY SAMPLE BY ',
            ' MODIFY TTL ',
            ' MODIFY SETTING ',
            ' RESET SETTING ',
            ' MODIFY COMMENT ',
        ] as $kind) {
            static::assertStringContainsString($kind, $text);
        }

        static::assertCount(5, $before);
        static::assertSame($before, $client->fetchAll(sprintf($rows, 'notes')));
        static::assertSame([['name' => 'a']], $client->fetchAll('SELECT name FROM ' . self::DATABASE . '.clients'));
    }

    public function test_a_changed_default_keeps_the_old_rows(): void
    {
        $client = clickhouse_client($this->transport);
        $id = clickhouse_column('id', 'UInt64');
        $options = clickhouse_table_options(orderBy: ['id']);
        $this->transport->execute(clickhouse_table('t', [$id], $options, self::DATABASE)->toSql());
        $this->transport->execute('INSERT INTO ' . self::DATABASE . '.t VALUES (1)');

        foreach (['1', '2'] as $default) {
            $this->migrate(clickhouse_catalog([clickhouse_database(self::DATABASE, [
                clickhouse_table('t', [$id, clickhouse_column('v', 'UInt8', DefaultKind::DEFAULT, $default)], $options),
            ])]));
        }

        $this->transport->execute('INSERT INTO ' . self::DATABASE . '.t (id) VALUES (2)');

        static::assertSame(
            [['v' => 1], ['v' => 2]],
            $client->fetchAll('SELECT v FROM ' . self::DATABASE . '.t ORDER BY id'),
        );
    }

    public function test_a_default_with_a_function_that_the_same_diff_adds(): void
    {
        $id = clickhouse_column('id', 'UInt64');
        $options = clickhouse_table_options(orderBy: ['id']);
        $this->transport->execute(clickhouse_table('t', [$id], $options, self::DATABASE)->toSql());

        static::assertSame(
            [
                'CREATE FUNCTION `flow_catalog_diff_test_f` AS x -> x + 1',
                'ALTER TABLE `'
                    . self::DATABASE
                    . '`.`t` ADD COLUMN `v` UInt64 DEFAULT flow_catalog_diff_test_f(id) AFTER `id`',
            ],
            $this->migrate(clickhouse_catalog([clickhouse_database(self::DATABASE, [
                clickhouse_table(
                    't',
                    [$id, clickhouse_column('v', 'UInt64', DefaultKind::DEFAULT, 'flow_catalog_diff_test_f(id)')],
                    $options,
                ),
            ])], [clickhouse_sql_function('flow_catalog_diff_test_f', 'x -> x + 1')])),
        );
    }

    public function test_a_changed_view_and_a_changed_materialized_view(): void
    {
        $client = clickhouse_client($this->transport);
        $id = clickhouse_column('id', 'UInt64');
        $options = clickhouse_table_options(orderBy: ['id']);
        $tables = [clickhouse_table('source', [$id], $options), clickhouse_table('copy', [$id], $options)];
        $from = ' FROM ' . self::DATABASE . '.source';

        foreach (['id', 'id + 10'] as $expression) {
            $statements = $this->migrate(clickhouse_catalog([clickhouse_database(
                self::DATABASE,
                $tables,
                [clickhouse_view('v', "SELECT {$expression} AS id" . $from)],
                [clickhouse_materialized_view('m', 'copy', "SELECT {$expression} AS id" . $from)],
            )]));
            $client->execute('INSERT INTO ' . self::DATABASE . '.source VALUES (1)');
        }

        static::assertSame(
            [
                'CREATE OR REPLACE VIEW `' . self::DATABASE . '`.`v` AS SELECT id + 10 AS id' . $from,
                'ALTER TABLE `' . self::DATABASE . '`.`m` MODIFY QUERY SELECT id + 10 AS id' . $from,
            ],
            $statements,
        );
        static::assertSame(
            [['id' => '1'], ['id' => '11']],
            $client->fetchAll('SELECT toString(id) AS id FROM ' . self::DATABASE . '.copy ORDER BY copy.id'),
        );
    }

    public function test_only_the_view_that_uses_a_new_column_gets_a_statement(): void
    {
        $id = clickhouse_column('id', 'UInt64');
        $options = clickhouse_table_options(orderBy: ['id']);
        $from = ' FROM ' . self::DATABASE . '.t';
        $same = clickhouse_view('same', 'SELECT id' . $from);
        $star = clickhouse_view('star', 'SELECT *' . $from);

        $this->migrate(clickhouse_catalog([clickhouse_database(
            self::DATABASE,
            [clickhouse_table('t', [$id], $options)],
            [$same, $star, clickhouse_view('used', 'SELECT id' . $from)],
        )]));

        static::assertSame(
            [
                'ALTER TABLE `' . self::DATABASE . '`.`t` ADD COLUMN `day` Date AFTER `id`',
                'CREATE OR REPLACE VIEW `' . self::DATABASE . '`.`used` AS SELECT id, day' . $from,
            ],
            $this->migrate(clickhouse_catalog([clickhouse_database(
                self::DATABASE,
                [clickhouse_table('t', [$id, clickhouse_column('day', 'Date')], $options)],
                [$same, $star, clickhouse_view('used', 'SELECT id, day' . $from)],
            )])),
        );
    }

    public function test_a_second_database_is_added_and_removed(): void
    {
        $database = clickhouse_database(self::DATABASE);

        static::assertSame(
            [
                'CREATE DATABASE `' . self::OTHER_DATABASE . '`',
                'CREATE TABLE `' . self::OTHER_DATABASE . '`.`t` (`id` UInt64) ENGINE = MergeTree ORDER BY tuple()',
            ],
            $this->migrate(clickhouse_catalog([
                $database,
                clickhouse_database(self::OTHER_DATABASE, [
                    clickhouse_table('t', [clickhouse_column('id', 'UInt64')]),
                ]),
            ])),
        );
        static::assertSame(
            ['DROP DATABASE `' . self::OTHER_DATABASE . '`'],
            $this->migrate(clickhouse_catalog([$database]), [self::DATABASE, self::OTHER_DATABASE]),
        );
    }
}
