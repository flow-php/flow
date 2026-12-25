<?php

declare(strict_types=1);

namespace Flow\ClickHouse\Tests\Unit\Schema;

use Flow\ClickHouse\Exception\QueryException;
use Flow\ClickHouse\Exception\SchemaException;
use Flow\ClickHouse\Schema\Catalog;
use Flow\ClickHouse\Schema\ClientCatalogProvider;
use Flow\ClickHouse\Schema\Column;
use Flow\ClickHouse\Schema\Exclusion\SchemaObjectType;
use Flow\ClickHouse\Schema\Table;
use Flow\ClickHouse\Schema\View;
use Flow\ClickHouse\Tests\Context\RecordedTablesContext;
use Flow\ClickHouse\Tests\Double\ScriptedTransport;
use Generator;
use InvalidArgumentException;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\Attributes\TestWith;
use PHPUnit\Framework\TestCase;

use function array_column;
use function array_fill_keys;
use function array_keys;
use function array_map;
use function array_slice;
use function array_unique;
use function array_values;
use function count;
use function Flow\ClickHouse\DSL\clickhouse_catalog;
use function Flow\ClickHouse\DSL\clickhouse_client;
use function Flow\ClickHouse\DSL\clickhouse_client_catalog_provider;
use function Flow\ClickHouse\DSL\clickhouse_database;
use function Flow\ClickHouse\DSL\clickhouse_exclude_any;
use function Flow\ClickHouse\DSL\clickhouse_exclude_exact;
use function Flow\ClickHouse\DSL\clickhouse_exclude_scoped;
use function Flow\ClickHouse\DSL\clickhouse_materialized_view;
use function Flow\ClickHouse\DSL\clickhouse_sql_function;
use function Flow\ClickHouse\DSL\clickhouse_view;
use function implode;

use const SORT_REGULAR;

final class ClientCatalogProviderTest extends TestCase
{
    public function test_the_query_quotes_the_names_only_in_the_engine(): void
    {
        $context = new RecordedTablesContext();
        $context->client(['e2_no_clause'])->table('e2_no_clause');

        static::assertSame(<<<'SQL'
            SELECT t.name AS name, t.engine AS engine, e.engine_full AS engine_full, t.create_table_query AS create_table_query, t.sorting_key AS sorting_key, t.primary_key AS primary_key, t.partition_key AS partition_key, t.sampling_key AS sampling_key, t.comment AS comment, t.as_select AS as_select, t.target_database AS target_database, t.target_table AS target_table
            FROM system.tables AS t INNER JOIN (
                SELECT database, name, engine_full FROM system.tables WHERE database = {database:String} AND name = {table:String}
                SETTINGS show_create_query_identifier_quoting_rule = 'always', print_pretty_type_names = 0
            ) AS e ON t.database = e.database AND t.name = e.name
            WHERE t.database = {database:String} AND name = {table:String}
            ORDER BY name
            SQL, $context->transport->queries[0]['sql']);
        static::assertSame(
            ['database' => 'catalog', 'table' => 'e2_no_clause'],
            $context->transport->queries[0]['parameters'],
        );
    }

    public function test_the_full_table(): void
    {
        $table = new RecordedTablesContext()->client(['u28_full'])->table('u28_full');

        static::assertSame(
            'CREATE TABLE `catalog`.`u28_full` ('
            . '`id` UInt64, '
            . "`day` Date DEFAULT toDate(created) COMMENT 'the day', "
            . "`created` DateTime64(3, 'UTC') CODEC(Delta(8), ZSTD(1)), "
            . '`name` LowCardinality(Nullable(String)), '
            . '`price` Decimal(18, 2) DEFAULT 0, '
            . "`name_upper` String MATERIALIZED upper(ifNull(name, '')), "
            . '`id_alias` UInt64 ALIAS id + 1, '
            . '`tags` Array(String), '
            . '`note` String TTL day + toIntervalDay(1), '
            . 'INDEX idx price TYPE minmax GRANULARITY 1, '
            . 'INDEX idx_set (id, note) TYPE set(100) GRANULARITY 4, '
            . 'CONSTRAINT positive CHECK price >= 0, '
            . "CONSTRAINT tricky CHECK note != 'it\\'s, a\\nCONSTRAINT x CHECK (1', "
            . "CONSTRAINT second CHECK (id > 0) AND (note != 'b')"
            . ') ENGINE = MergeTree PARTITION BY (toYYYYMM(day)) PRIMARY KEY (id) ORDER BY (id, day) '
            . "COMMENT 'a table'",
            $table->toSql(),
        );
        static::assertSame(
            [1, 2, 3, 4, 5, 6, 7, 8, 9],
            array_map(static fn(Column $column): ?int => $column->position, $table->columns),
        );
    }

    public function test_ephemeral_columns_projections_and_a_sampling_key(): void
    {
        static::assertSame(
            'CREATE TABLE `catalog`.`u49_t` ('
            . '`id` UInt64, '
            . '`name` String, '
            . '`day` Date, '
            . "`eph` String EPHEMERAL defaultValueOfTypeName('String'), "
            . '`eph_expr` UInt64 EPHEMERAL id + 1, '
            . "`eph_n` Nullable(UInt8) EPHEMERAL defaultValueOfTypeName('Nullable(UInt8)'), "
            . '`from_eph` String DEFAULT upper(eph), '
            . "PROJECTION by_name (SELECT id, name WHERE name != 'a, (b' ORDER BY name), "
            . 'PROJECTION totals (SELECT day, count(), sum(id) GROUP BY day)'
            . ') ENGINE = MergeTree ORDER BY (day, intHash32(id)) SAMPLE BY intHash32(id)',
            new RecordedTablesContext()
                ->client(['u49_t'])
                ->table('u49_t')
                ->toSql(),
        );
    }

    public function test_keys_and_literals_with_the_words_of_the_clauses(): void
    {
        $names = new RecordedTablesContext()->client(['e2_names'])->table('e2_names')->options;
        $literals = new RecordedTablesContext()->client(['e2_literals'])->table('e2_literals')->options;

        static::assertSame(['TTL', 'SETTINGS', 'ttl_days', '`x ORDER BY y`'], $names->orderBy);
        static::assertSame('SETTINGS', $names->partitionBy);
        static::assertSame('`day` + toIntervalDay(`TTL`)', $names->ttl);
        static::assertSame(
            ['TTL'],
            new RecordedTablesContext()->client(['e2_one_name'])->table('e2_one_name')->options->orderBy,
        );
        static::assertSame(['id', "note = ' TTL it\\'s SETTINGS '"], $literals->orderBy);
        static::assertSame("note = ' ORDER BY ('", $literals->partitionBy);
        static::assertSame("`day` + toIntervalDay(1) WHERE `note` = ' SETTINGS a = 1 ORDER BY'", $literals->ttl);
        static::assertSame([], $literals->settings);
    }

    public function test_the_granularity_that_the_server_added_is_no_setting(): void
    {
        $context = new RecordedTablesContext();

        static::assertSame([], $context->client(['e2_smallest'])->table('e2_smallest')->options->settings);
        static::assertSame(
            "SELECT name, value FROM system.merge_tree_settings WHERE name = 'index_granularity'",
            $context->transport->queries[5]['sql'],
        );
    }

    public function test_another_granularity_stays_a_setting(): void
    {
        static::assertSame(
            ['index_granularity' => 4096],
            new RecordedTablesContext()
                ->client(['e2_smallest'], ['index_granularity = 8192' => 'index_granularity = 4096'])
                ->table('e2_smallest')
                ->options
                ->settings,
        );
    }

    public function test_an_assumed_constraint_and_names_that_need_quotes(): void
    {
        $table = new RecordedTablesContext()->client(['u28_odd'])->table('u28_odd');

        static::assertSame(['`odd, name` CHECK id > 0', 'assumed ASSUME id < 100'], $table->options->checks);
        static::assertSame(['id', 't', "a\nCONSTRAINT z CHECK 1"], $table->columnNames());
    }

    #[TestWith(['e2_ttl_group', 7])]
    #[TestWith(['u48_ttl_word', 7])]
    #[TestWith(['u48_prefix', 6])]
    public function test_a_table_is_described_only_when_its_text_has_the_word_ttl(string $name, int $queries): void
    {
        $context = new RecordedTablesContext();
        $table = $context->client([$name])->table($name);

        static::assertCount($queries, $context->transport->queries);
        static::assertSame(
            [null],
            array_unique(array_map(static fn(Column $column): ?string => $column->ttl, $table->columns)),
        );
    }

    public function test_the_description_is_read_from_the_quoted_table(): void
    {
        $context = new RecordedTablesContext();
        $table = $context->client(['p5c_ttl'])->table('p5c_ttl');

        static::assertSame('DESCRIBE TABLE `catalog`.`p5c_ttl`', $context->transport->queries[6]['sql']);
        static::assertSame('day + toIntervalDay(1)', $table->column('note')->ttl);
        static::assertSame('`day` + toIntervalYear(1)', $table->options->ttl);
    }

    /**
     * @param list<string> $key
     */
    #[TestWith(['id', ['id']])]
    #[TestWith(['b1', ['id']])]
    #[TestWith(['b2', ['a', 'b']])]
    #[TestWith(['b3', ['a', 'b']])]
    #[TestWith(['fn', ['toDate(ts)']])]
    #[TestWith(['sum', ['(a) + (b)']])]
    #[TestWith(['sum2', ['(a) + (b)']])]
    #[TestWith(['mix', ['a', '(a) + (b)']])]
    #[TestWith(['tup', ['a', 'b']])]
    #[TestWith(['mul', ['(a + b) * (a + 1)']])]
    #[TestWith(['none', []])]
    public function test_keys_lose_the_brackets_around_the_whole_text(string $form, array $key): void
    {
        $order = new RecordedTablesContext()->client(['u48_order_' . $form])->table('u48_order_' . $form)->options;
        $primary = new RecordedTablesContext()
            ->client(['u48_primary_' . $form])
            ->table('u48_primary_' . $form)
            ->options;
        $partition = new RecordedTablesContext()
            ->client(['u48_partition_' . $form])
            ->table('u48_partition_' . $form)
            ->options;

        static::assertSame($key, $order->orderBy);
        static::assertSame([], $order->primaryKey);
        static::assertSame($key, $primary->orderBy);
        static::assertSame([], $primary->primaryKey);
        static::assertSame($key === [] ? null : implode(', ', $key), $partition->partitionBy);
    }

    public function test_a_primary_key_that_is_shorter_than_the_sorting_key(): void
    {
        $options = new RecordedTablesContext()->client(['u48_prefix'])->table('u48_prefix')->options;

        static::assertSame(['a'], $options->primaryKey);
        static::assertSame(['a', 'b'], $options->orderBy);
    }

    #[TestWith(['e2_replacing', 'ReplacingMergeTree(`version`)'])]
    #[TestWith(['u45_buffer', "Buffer('u45', 'base', 1, 10, 100, 10000, 1000000, 10000000, 100000000)"])]
    #[TestWith(['u45_dist', "Distributed('default', 'u45', 'base', rand())"])]
    #[TestWith(['u45_file', "File('CSV')"])]
    #[TestWith(['u45_join_', 'Join(`ANY`, `LEFT`, `id`)'])]
    #[TestWith(['u45_kafka', 'Kafka'])]
    #[TestWith(['u45_log', 'Log'])]
    #[TestWith(['u45_memory', 'Memory'])]
    #[TestWith(['u45_merge_', "Merge('u45', '^ba')"])]
    #[TestWith(['u45_null_', '`Null`'])]
    #[TestWith(['u45_set_', 'Set'])]
    #[TestWith(['u45_stripelog', 'StripeLog'])]
    #[TestWith(['u45_tinylog', 'TinyLog'])]
    public function test_engines(string $name, string $engine): void
    {
        static::assertSame($engine, new RecordedTablesContext()->client([$name])->table($name)->options->engine);
    }

    public function test_settings_keep_their_type(): void
    {
        static::assertSame(
            [
                'kafka_broker_list' => 'localhost:9092',
                'kafka_topic_list' => 't',
                'kafka_group_name' => 'g',
                'kafka_format' => 'JSONEachRow',
            ],
            new RecordedTablesContext()->client(['u45_kafka'])->table('u45_kafka')->options->settings,
        );
        static::assertSame(
            ['a' => 0.9375, 'b' => "it's\n", 'c' => '1', 'd' => -1],
            new RecordedTablesContext()
                ->client(['e2_smallest'], [
                    'index_granularity = 8192' => "a = 0.9375, b = 'it\\'s\\n', c = '1', d = -1",
                ])
                ->table('e2_smallest')
                ->options
                ->settings,
        );
    }

    /**
     * @return Generator<string, array{string, array<string, string>}>
     */
    public static function managedForms(): Generator
    {
        yield 'types with an equals sign' => ['p7_types2', []];
        yield 'types' => ['p7_types', []];
        yield 'default expressions' => ['p7_defaults', []];
        yield 'comments with escapes' => ['p7_comments', []];
        yield 'codecs' => ['p7_codecs', []];
        yield 'indexes, checks and projections' => ['p7_parts', []];
        yield 'indexes with brackets' => ['p7_parts3', []];
        yield 'elements with the names of keywords' => ['p5c_tuple', []];
        yield 'default that uses a column named SETTINGS' => [
            'p6_all',
            [
                ' STATISTICS(tdigest, uniq)' => '',
                ' STATISTICS(uniq)' => '',
                ' SETTINGS (max_compress_block_size = 16777216)' => '',
                ' SETTINGS (min_compress_block_size = 65536)' => '',
            ],
        ];
    }

    /**
     * @param array<string, string> $replace
     */
    #[DataProvider('managedForms')]
    public function test_a_difference_of_form_only(string $name, array $replace): void
    {
        $table = new RecordedTablesContext()
            ->client([$name], $replace)
            ->table($name);

        static::assertEquals($table, Table::fromArray($table->normalize()));
        static::assertGreaterThan(0, count($table->columns));
    }

    public function test_the_type_has_the_form_of_the_create_statement(): void
    {
        $table = new RecordedTablesContext()->client(['p7_types2'])->table('p7_types2');

        static::assertSame(
            "JSON(max_dynamic_types = 5, `x.y` Enum8('k=v' = 1), SKIP REGEXP 'a=b')",
            $table->column('a')->type,
        );
        static::assertSame('Tuple(`p=q` JSON(max_dynamic_paths = 1), r Dynamic)', $table->column('c')->type);
    }

    public function test_an_index_keeps_the_brackets_of_the_server(): void
    {
        static::assertContains(
            'c ((id, s)) TYPE bloom_filter GRANULARITY 1',
            new RecordedTablesContext()->client(['p7_parts3'])->table('p7_parts3')->options->indexes,
        );
    }

    /**
     * @return Generator<string, array{string, array<string, string>, string}>
     */
    public static function refusedTables(): Generator
    {
        $exclude = static fn(string $name): string => " Exclude the table with clickhouse_exclude_exact('{$name}').";

        foreach (['u45_mysql', 'u45_pg', 'u45_s3', 'u45_url', 'u45_kafka_secret'] as $name) {
            yield $name => [
                $name,
                [],
                "Table \"catalog.{$name}\" has a secret that the server hides as [HIDDEN], so the catalog cannot describe it. Exclude it with clickhouse_exclude_exact('{$name}').",
            ];
        }

        yield 'secret in the CREATE text only' => [
            'e2_smallest',
            ['CREATE TABLE' => 'CREATE [HIDDEN] TABLE'],
            "Table \"catalog.e2_smallest\" has a secret that the server hides as [HIDDEN], so the catalog cannot describe it. Exclude it with clickhouse_exclude_exact('e2_smallest').",
        ];
        yield 'dictionary' => [
            'u45_dict',
            [],
            "\"catalog.u45_dict\" is a Dictionary, and the catalog cannot describe it. Exclude it with clickhouse_exclude_exact('u45_dict').",
        ];
        yield 'view' => [
            'u42_v',
            [],
            '"catalog.u42_v" is a View, not a table. Read it with clickhouse_client_catalog_provider().',
        ];
        yield 'materialized view' => [
            'p4_mv',
            [],
            '"catalog.p4_mv" is a View, not a table. Read it with clickhouse_client_catalog_provider().',
        ];
        yield 'materialized view that the catalog cannot describe' => [
            'p4_mv_own',
            [],
            "\"catalog.p4_mv_own\" is a view that the catalog cannot describe. Exclude it with clickhouse_exclude_exact('p4_mv_own').",
        ];
        yield 'statistics of a column' => [
            'p5c_other',
            [],
            'Table "catalog.p5c_other" has a part that the catalog cannot hold. The server has: `s` UInt64 STATISTICS(tdigest). The catalog can write: `s` UInt64.'
                . $exclude('p5c_other'),
        ];
        yield 'settings of a column' => [
            'p5c_other',
            [' STATISTICS(tdigest)' => ''],
            'Table "catalog.p5c_other" has a part that the catalog cannot hold. The server has: `n` String CODEC(ZSTD(1)) SETTINGS (max_compress_block_size = 16777216). The catalog can write: `n` String CODEC(ZSTD(1)).'
                . $exclude('p5c_other'),
        ];
        yield 'invented clause of a column' => [
            'u45_log',
            ['`id` UInt64' => '`id` UInt64 INVENTED(1)'],
            'Table "catalog.u45_log" has a part that the catalog cannot hold. The server has: `id` UInt64 INVENTED(1). The catalog can write: `id` UInt64.'
                . $exclude('u45_log'),
        ];
        yield 'invented clause of an EPHEMERAL column' => [
            'u49_t',
            ['`eph` String EPHEMERAL' => '`eph` String EPHEMERAL INVENTED'],
            "Table \"catalog.u49_t\" has a part that the catalog cannot hold. The server has: `eph` String EPHEMERAL INVENTED. The catalog can write: `eph` String EPHEMERAL defaultValueOfTypeName('String')."
                . $exclude('u49_t'),
        ];
        yield 'projection that is an index' => [
            'p7_proj_index',
            [],
            'Table "catalog.p7_proj_index" has a part that the catalog cannot hold. The server has: PROJECTION i INDEX a TYPE basic. The catalog can write: PROJECTION i (a).'
                . $exclude('p7_proj_index'),
        ];
        yield 'invented clause of an index' => [
            'u28_full',
            ['minmax GRANULARITY 1' => 'minmax GRANULARITY 1 INVENTED'],
            'Table "catalog.u28_full" has a part that the catalog cannot hold. The server has: INDEX idx price TYPE minmax GRANULARITY 1 INVENTED. The catalog can write: INDEX idx (price) TYPE minmax GRANULARITY 1.'
                . $exclude('u28_full'),
        ];
        yield 'invented kind of part' => [
            'u45_log',
            ['`name` String' => '`name` String, TRIGGER x (1, 2)'],
            'Table "catalog.u45_log" has a part that Flow does not know: TRIGGER x (1, 2).' . $exclude('u45_log'),
        ];
        yield 'column without a row in system.columns' => [
            'u45_log',
            ['`name` String' => '`name` String, `new` String'],
            'Table "catalog.u45_log" has a part that Flow does not know: `new` String.' . $exclude('u45_log'),
        ];
        yield 'constraint without a row in system.constraints' => [
            'u45_log',
            ['`name` String' => '`name` String, CONSTRAINT x CHECK 1'],
            'Table "catalog.u45_log" has a part that Flow does not know: CONSTRAINT x CHECK 1.' . $exclude('u45_log'),
        ];
        yield 'invented clause of the table' => [
            'e2_replacing',
            ['ORDER BY `id`' => 'ORDER BY `id` INVENTED KEY `id`'],
            'Table "catalog.e2_replacing" has a part that the catalog cannot hold. The server has: ORDER BY `id` INVENTED KEY `id`. The catalog can write: ORDER BY (id).'
                . $exclude('e2_replacing'),
        ];
        yield 'setting that PHP cannot hold' => [
            'e2_smallest',
            ['index_granularity = 8192' => 'a = 18446744073709551615'],
            'Table "catalog.e2_smallest" has a part that Flow does not know: SETTINGS a = 18446744073709551615.'
                . $exclude('e2_smallest'),
        ];
    }

    /**
     * @param array<string, string> $replace
     */
    #[DataProvider('refusedTables')]
    public function test_a_table_that_the_catalog_cannot_describe(string $name, array $replace, string $message): void
    {
        $this->expectException(SchemaException::class);
        $this->expectExceptionMessageIs($message);

        new RecordedTablesContext()
            ->client([$name], $replace)
            ->table($name);
    }

    public function test_a_table_that_does_not_exist(): void
    {
        $this->expectException(SchemaException::class);
        $this->expectExceptionMessageIs(
            'Table "shop.orders" does not exist. Check the name and the database of the connection.',
        );

        clickhouse_client(new ScriptedTransport()->willStream([], []))->table('shop.orders');
    }

    public function test_a_name_that_is_no_table_name(): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessageIs('"a.b.c" is not a ClickHouse table name. Use "table" or "database.table".');

        clickhouse_client(new ScriptedTransport())->table('a.b.c');
    }

    public function test_the_catalog(): void
    {
        $context = new RecordedTablesContext();

        static::assertEquals(
            clickhouse_catalog([
                clickhouse_database(
                    'catalog',
                    [new RecordedTablesContext()->client(['e2_smallest'])->table('e2_smallest')],
                    [
                        clickhouse_view('p4_v_odd `x', 'SELECT id AS `x y` FROM catalog.p4_src'),
                        clickhouse_view('p4_v_param', 'SELECT id FROM catalog.p4_src WHERE id = {p:UInt64}'),
                        clickhouse_view('u42_v', 'SELECT 1 AS x'),
                    ],
                    [
                        clickhouse_materialized_view('p4_mv', 'p4_src', 'SELECT id FROM catalog.`a.b`'),
                        clickhouse_materialized_view(
                            'p4_mv_other',
                            'stats.my TO target',
                            'SELECT id FROM catalog.p4_src',
                        ),
                    ],
                ),
            ], [
                clickhouse_sql_function('linear', '(x, k) -> (x * k)'),
                clickhouse_sql_function('a AS `b', 'x -> x'),
            ]),
            clickhouse_client_catalog_provider($context->catalogClient([
                'e2_smallest',
                'p4_mv',
                'p4_mv_other',
                'p4_v_odd `x',
                'p4_v_param',
                'u42_v',
            ], [
                ['name' => 'linear', 'create_query' => 'CREATE FUNCTION linear AS (x, k) -> (x * k)'],
                ['name' => 'a AS `b', 'create_query' => 'CREATE FUNCTION `a AS \\`b` AS x -> x'],
            ]))->get(),
        );
        static::assertSame('SELECT name FROM system.databases ORDER BY name', $context->transport->queries[0]['sql']);
        static::assertSame(
            "SELECT name, create_query FROM system.functions WHERE origin = 'SQLUserDefined' ORDER BY name",
            $context->transport->queries[11]['sql'],
        );
        static::assertSame(
            'DESCRIBE TABLE (SELECT id FROM catalog.`a.b`) SETTINGS print_pretty_type_names = 0',
            $context->transport->queries[7]['sql'],
        );
    }

    #[TestWith(['u45_dict'])]
    #[TestWith(['u45_mysql'])]
    #[TestWith(['p7_proj_index'])]
    #[TestWith(['p4_mv_own'])]
    #[TestWith(['p4_mv_dot'])]
    #[TestWith(['p4_mv_refresh'])]
    #[TestWith(['p4_v_columns'])]
    #[TestWith(['p4_v_comment'])]
    #[TestWith(['p4_v_security'])]
    #[TestWith(['p6_v_type'])]
    #[TestWith(['p6_v_name'])]
    #[TestWith(['p6_mv_type'])]
    public function test_an_object_that_the_catalog_cannot_describe_is_unmanaged(string $name): void
    {
        static::assertEquals(
            new Catalog([clickhouse_database('catalog')], unmanaged: ['catalog.' . $name]),
            clickhouse_client_catalog_provider(new RecordedTablesContext()->catalogClient([$name]))->get(),
        );
    }

    /**
     * @return Generator<string, array{string, string, list<array{name: string, type: string}>, bool}>
     */
    public static function views_with_the_columns_of_their_creation(): Generator
    {
        $id = ['name' => 'id', 'type' => 'UInt64'];
        $both = [$id, ['name' => 'day', 'type' => 'Date']];

        yield 'the same columns' => ['SELECT id FROM catalog.t', 'UInt64', [$id], true];
        yield 'another type' => ['SELECT id FROM catalog.t', 'String', [$id], false];
        yield 'a lost column' => ['SELECT * FROM catalog.t', 'UInt64', [$both[1]], false];
        yield 'a new column' => ['SELECT * FROM catalog.t', 'UInt64', $both, true];
        yield 'a new column, with DISTINCT' => ['SELECT DISTINCT * FROM catalog.t', 'UInt64', $both, true];
        yield 'a new column, of one table' => ['SELECT 1 AS x, `a b`.* FROM catalog.t AS `a b`', 'UInt64', $both, true];
        yield 'a new column, in a subquery' => [
            'SELECT x.* FROM (SELECT * FROM catalog.t) AS x',
            'UInt64',
            $both,
            true,
        ];
        yield 'more columns by name' => ['SELECT id, day FROM catalog.t', 'UInt64', $both, false];
        yield 'a multiplication' => ['SELECT id * 1 AS id, day FROM catalog.t', 'UInt64', $both, false];
        yield 'count' => ['SELECT count(*) AS id, day FROM catalog.t', 'UInt64', $both, false];
        yield 'a literal' => ["SELECT id, day FROM catalog.t WHERE a = 'it\\'s, *'", 'UInt64', $both, false];
        yield 'a name' => ['SELECT id, day FROM catalog.`a, *`', 'UInt64', $both, false];
        yield 'comments' => ["SELECT id, /*, * */ day -- , *\nFROM catalog.t", 'UInt64', $both, false];
    }

    /**
     * @param list<array{name: string, type: string}> $described
     */
    #[DataProvider('views_with_the_columns_of_their_creation')]
    public function test_a_view_with_the_columns_of_its_creation(
        string $query,
        string $type,
        array $described,
        bool $isManaged,
    ): void {
        $column = 'id';
        $transport = new ScriptedTransport()
            ->willStream([], [
                [
                    'name' => 'v',
                    'engine' => 'View',
                    'create_table_query' => "CREATE VIEW catalog.v (`{$column}` {$type}) AS {$query}",
                    'as_select' => $query,
                ]
                    + array_fill_keys([
                        'engine_full',
                        'sorting_key',
                        'primary_key',
                        'partition_key',
                        'sampling_key',
                        'comment',
                        'target_database',
                        'target_table',
                    ], ''),
            ])
            ->willStream([], [
                ['table' => 'v', 'name' => $column, 'type' => $type, 'position' => 1]
                    + array_fill_keys(['default_kind', 'default_expression', 'comment', 'compression_codec'], ''),
            ])
            ->willStream([], [])
            ->willStream([], [])
            ->willStream([], [])
            ->willStream([], [['name' => 'index_granularity', 'value' => '8192']])
            ->willStream([], $described);

        static::assertInstanceOf(
            $isManaged ? View::class : SchemaException::class,
            new ClientCatalogProvider(clickhouse_client($transport))->read('catalog')['v'],
        );
    }

    public function test_a_view_whose_definition_the_server_refuses_is_unmanaged(): void
    {
        $context = new RecordedTablesContext();
        $client = $context->client(['p6_v_broken']);
        $context->transport->willRefuse(QueryException::refused(
            404,
            'Code: 60. DB::Exception: Unknown table expression identifier catalog.dropped. (UNKNOWN_TABLE)',
            'DESCRIBE',
            null,
        ));

        static::assertInstanceOf(
            SchemaException::class,
            new ClientCatalogProvider($client)->read('catalog')['p6_v_broken'],
        );
    }

    public function test_a_lost_connection_does_not_make_a_view_unmanaged(): void
    {
        $context = new RecordedTablesContext();
        $client = $context->client(['p6_v_broken']);
        $lost = QueryException::cannotConnect('http://localhost:8123', 7, 'DESCRIBE');
        $context->transport->willRefuse($lost);

        $this->expectExceptionObject($lost);

        new ClientCatalogProvider($client)->read('catalog');
    }

    #[TestWith(['linear', 'CREATE FUNCTION linear AS (x, k) -> (x * k)', '(x, k) -> (x * k)'])]
    #[TestWith(['a AS `b', 'CREATE FUNCTION `a AS \\`b` AS x -> x', 'x -> x'])]
    #[TestWith(['flow_diff_f', 'CREATE FUNCTION flow_diff_f AS x -> x', 'x -> x'])]
    public function test_a_function_by_its_name(string $name, string $query, string $expression): void
    {
        $transport = new ScriptedTransport()->willStream([], [['name' => $name, 'create_query' => $query]]);

        static::assertEquals(
            clickhouse_sql_function($name, $expression),
            new ClientCatalogProvider(clickhouse_client($transport))->function($name),
        );
        static::assertSame(
            [[
                'sql' => "SELECT name, create_query FROM system.functions WHERE origin = 'SQLUserDefined' AND name = {name:String} ORDER BY name",
                'parameters' => ['name' => $name],
            ]],
            $transport->queries,
        );
    }

    public function test_a_function_that_does_not_exist(): void
    {
        $this->expectException(SchemaException::class);
        $this->expectExceptionMessageIs(
            'Function "f" does not exist. Check the name. Only a function made with CREATE FUNCTION can be read.',
        );

        new ClientCatalogProvider(clickhouse_client(new ScriptedTransport()->willStream([], [])))->function('f');
    }

    public function test_a_function_that_the_catalog_cannot_describe(): void
    {
        $this->expectException(SchemaException::class);
        $this->expectExceptionMessageIs(
            "Function \"f\" has a text that Flow does not know: CREATE FUNCTION f INVENTED AS x -> x. Exclude it with clickhouse_exclude_exact('f').",
        );

        new ClientCatalogProvider(clickhouse_client(new ScriptedTransport()->willStream([], [
            ['name' => 'f', 'create_query' => 'CREATE FUNCTION f INVENTED AS x -> x'],
        ])))->function('f');
    }

    public function test_a_function_that_the_catalog_cannot_describe_is_unmanaged(): void
    {
        static::assertEquals(
            new Catalog([clickhouse_database('catalog')], unmanaged: ['catalog.u45_dict', 'f']),
            clickhouse_client_catalog_provider(new RecordedTablesContext()->catalogClient(['u45_dict'], [
                ['name' => 'f', 'create_query' => 'CREATE FUNCTION f INVENTED AS x -> x'],
            ]))->get(),
        );
    }

    public function test_objects_that_flow_and_the_server_make_are_left_out(): void
    {
        static::assertEquals(
            clickhouse_catalog([clickhouse_database('catalog')]),
            clickhouse_client_catalog_provider(new RecordedTablesContext()->catalogClient([
                '.inner.p4_mv_own',
                '.inner_id.1fa26afa',
                'flow_diff_0123456789abcdef',
                'flow_diff_fedcba9876543210',
            ], [[
                'name' => 'flow_diff_00000000000000ff',
                'create_query' => 'CREATE FUNCTION flow_diff_00000000000000ff AS x -> x',
            ]]))->get(),
        );
    }

    public function test_a_table_of_the_comparator_can_be_read_by_its_name(): void
    {
        static::assertSame(
            'flow_diff_0123456789abcdef',
            new RecordedTablesContext()
                ->client(['flow_diff_0123456789abcdef'])
                ->table('flow_diff_0123456789abcdef')
                ->name,
        );
    }

    #[TestWith(['flow_diff_orders'])]
    #[TestWith(['flow_diff_0123456789abcde'])]
    #[TestWith(['flow_diff_0123456789abcdef0'])]
    #[TestWith(['my_flow_diff_0123456789abcdef'])]
    public function test_an_object_of_the_developer_with_a_similar_name_stays(string $name): void
    {
        static::assertEquals(
            clickhouse_catalog([clickhouse_database('catalog')], [clickhouse_sql_function($name, 'x -> x')]),
            clickhouse_client_catalog_provider(new RecordedTablesContext()->catalogClient(['.inner.p4_mv_own'], [
                ['name' => $name, 'create_query' => "CREATE FUNCTION {$name} AS x -> x"],
            ]))->get(),
        );
    }

    public function test_excluded_objects_are_in_neither_list(): void
    {
        $catalog = clickhouse_client_catalog_provider(
            new RecordedTablesContext()->catalogClient([
                'e2_smallest',
                'p4_mv_dot',
                'p6_v_broken',
                'u45_dict',
                'u45_memory',
            ], [
                ['name' => 'f', 'create_query' => 'CREATE FUNCTION f AS x -> x'],
                ['name' => 'g', 'create_query' => 'CREATE FUNCTION g AS x -> x'],
            ]),
            exclusionPolicy: clickhouse_exclude_any(
                clickhouse_exclude_exact('u45_dict'),
                clickhouse_exclude_scoped(clickhouse_exclude_exact('e2_smallest'), SchemaObjectType::TABLE, 'catalog'),
                clickhouse_exclude_scoped(clickhouse_exclude_exact('p6_v_broken'), SchemaObjectType::VIEW),
                clickhouse_exclude_scoped(clickhouse_exclude_exact('p4_mv_dot'), SchemaObjectType::MATERIALIZED_VIEW),
                clickhouse_exclude_scoped(clickhouse_exclude_exact('f'), SchemaObjectType::FUNCTION),
            ),
        )->get();

        static::assertSame(['u45_memory'], $catalog->get('catalog')->tableNames());
        static::assertSame([], $catalog->get('catalog')->views);
        static::assertSame([], $catalog->get('catalog')->materializedViews);
        static::assertEquals([clickhouse_sql_function('g', 'x -> x')], $catalog->functions());
        static::assertSame([], $catalog->unmanaged);
    }

    public function test_named_databases(): void
    {
        $transport = new ScriptedTransport()
            ->willStream([], [['name' => 'default'], ['name' => 'shop'], ['name' => 'stats']])
            ->willStream([], [])
            ->willStream([], [])
            ->willStream([], []);
        $catalog = clickhouse_client_catalog_provider(
            clickhouse_client($transport),
            ['stats', 'shop', 'missing'],
        )->get();

        static::assertSame(['shop', 'stats'], $catalog->names());
        static::assertFalse($catalog->has('missing'));
        static::assertSame(
            [[], ['database' => 'shop'], ['database' => 'stats'], []],
            array_column($transport->queries, 'parameters'),
        );

        $this->expectException(SchemaException::class);

        $catalog->get('missing');
    }

    public function test_the_whole_database_needs_one_query_for_each_source(): void
    {
        $context = new RecordedTablesContext();
        $tables = new ClientCatalogProvider($context->client(['p5c_ttl', 'u42_v', 'u48_prefix', 'u49_lit']))->read(
            'catalog',
        );

        static::assertSame(['p5c_ttl', 'u42_v', 'u48_prefix', 'u49_lit'], array_keys($tables));
        static::assertInstanceOf(Table::class, $tables['p5c_ttl']);
        static::assertInstanceOf(View::class, $tables['u42_v']);
        static::assertInstanceOf(Table::class, $tables['u48_prefix']);
        static::assertInstanceOf(Table::class, $tables['u49_lit']);
        static::assertSame(['id', 'a', 'b', 'ts'], $tables['u48_prefix']->columnNames());
        static::assertCount(2, $tables['u49_lit']->options->projections);
        static::assertCount(8, $context->transport->queries);
        static::assertSame(
            [['database' => 'catalog']],
            array_values(array_unique(
                array_slice(array_column($context->transport->queries, 'parameters'), 0, 5),
                SORT_REGULAR,
            )),
        );
    }
}
