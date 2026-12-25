<?php

declare(strict_types=1);

namespace Flow\ClickHouse\Tests\Unit\Schema\Diff;

use Flow\ClickHouse\Client\QuerySummary;
use Flow\ClickHouse\Exception\QueryException;
use Flow\ClickHouse\Exception\SchemaException;
use Flow\ClickHouse\Schema\ClientCatalogProvider;
use Flow\ClickHouse\Schema\DefaultKind;
use Flow\ClickHouse\Schema\Diff\ServerExpressions;
use Flow\ClickHouse\Tests\Context\ServerTextsContext;
use PHPUnit\Framework\Attributes\TestWith;
use PHPUnit\Framework\TestCase;

use function array_column;
use function array_unique;
use function Flow\ClickHouse\DSL\clickhouse_column;
use function Flow\ClickHouse\DSL\clickhouse_sql_function;
use function Flow\ClickHouse\DSL\clickhouse_table;
use function Flow\ClickHouse\DSL\clickhouse_table_options;
use function Flow\ClickHouse\DSL\clickhouse_view;
use function preg_match_all;

final class ServerExpressionsTest extends TestCase
{
    #[TestWith(['MergeTree', 'MergeTree'])]
    #[TestWith(["ReplicatedMergeTree('/path', '{replica}')", 'MergeTree'])]
    #[TestWith(['ReplicatedMergeTree', 'MergeTree'])]
    #[TestWith(["ReplicatedReplacingMergeTree('/path', '{replica}', version)", 'ReplacingMergeTree(version)'])]
    #[TestWith(['ReplicatedReplacingMergeTree(version)', 'ReplacingMergeTree(version)'])]
    #[TestWith(['ReplacingMergeTree(version)', 'ReplacingMergeTree(version)'])]
    public function test_a_table_of_the_mergetree_family(string $engine, string $plainEngine): void
    {
        $context = new ServerTextsContext();
        $context->willWriteTable(clickhouse_table(
            'x',
            [clickhouse_column('id', 'UInt64', codec: 'Delta(8)')],
            clickhouse_table_options(engine: $plainEngine, orderBy: ['id']),
            'shop',
        ));

        static::assertEquals(
            clickhouse_table(
                'orders',
                [clickhouse_column('id', 'UInt64', codec: 'Delta(8)')],
                clickhouse_table_options(engine: $engine, orderBy: ['id']),
                'shop',
            )->normalize(),
            ['columns' => [
                ['position' => null] + clickhouse_column('id', 'UInt64', codec: 'Delta(8)')->normalize(),
            ]] + new ServerExpressions($context->client())
                ->writtenTable('shop', clickhouse_table(
                    'orders',
                    [clickhouse_column('id', 'UInt64', codec: 'Delta')],
                    clickhouse_table_options(engine: $engine, orderBy: ['id']),
                    'shop',
                ))
                ->normalize(),
        );
        static::assertSame(
            [
                'CREATE TABLE `shop`.`flow_diff_X` (`id` UInt64 CODEC(Delta)) ENGINE = '
                    . $plainEngine
                    . ' ORDER BY (id)',
                'DROP TABLE IF EXISTS `shop`.`flow_diff_X`',
            ],
            $context->sentStatements(),
        );
    }

    public function test_the_engine_of_a_mergetree_table_is_the_text_of_the_server(): void
    {
        $columns = [clickhouse_column('id', 'UInt64'), clickhouse_column('version', 'UInt64')];
        $context = new ServerTextsContext();
        $context->willWriteTable(clickhouse_table(
            'x',
            $columns,
            clickhouse_table_options('ReplacingMergeTree(`version`)', ['id']),
            'shop',
        ));

        static::assertSame(
            'ReplacingMergeTree(`version`)',
            new ServerExpressions($context->client())
                ->writtenTable('shop', clickhouse_table(
                    'orders',
                    $columns,
                    clickhouse_table_options('ReplacingMergeTree( version )', ['id']),
                    'shop',
                ))
                ->options
                ->engine,
        );
    }

    public function test_a_table_outside_the_mergetree_family_is_only_its_columns(): void
    {
        $context = new ServerTextsContext();
        $context->willWriteTable(clickhouse_table(
            'x',
            [clickhouse_column('id', 'UInt64', codec: 'Delta(8)')],
            clickhouse_table_options(engine: 'Memory'),
            'shop',
        ));
        $options = clickhouse_table_options(engine: 'Kafka', settings: ['kafka_format' => 'CSV'], comment: 'a queue');
        $table = new ServerExpressions($context->client())->writtenTable('shop', clickhouse_table(
            'queue',
            [clickhouse_column('id', 'UInt64', codec: 'Delta')],
            $options,
        ));

        static::assertSame('Delta(8)', $table->column('id')->codec);
        static::assertEquals($options, $table->options);
        static::assertSame('queue', $table->name);
        static::assertSame(
            [
                'CREATE TABLE `shop`.`flow_diff_X` (`id` UInt64 CODEC(Delta)) ENGINE = Memory',
                'DROP TABLE IF EXISTS `shop`.`flow_diff_X`',
            ],
            $context->sentStatements(),
        );
    }

    #[TestWith(["Merge(currentDatabase(), '^x')", "Merge('shop', '^x')"])]
    #[TestWith(["Merge( CURRENT_DATABASE( ) , '^x')", "Merge( 'shop' , '^x')"])]
    #[TestWith(["Merge(database(), '^x')", "Merge('shop', '^x')"])]
    #[TestWith(["Merge('', '^x')", "Merge('shop', '^x')"])]
    #[TestWith(["Merge(REGEXP('^s'), '')", "Merge(REGEXP('^s'), '')"])]
    #[TestWith(["Buffer(currentDatabase(), '', 1)", "Buffer('shop', '', 1)"])]
    #[TestWith(["Buffer('', 'x', 1)", "Buffer('shop', 'x', 1)"])]
    #[TestWith(['Distributed(default, currentDatabase(), x)', "Distributed(default, 'shop', x)"])]
    #[TestWith(["Distributed('a, b', database(), x, id)", "Distributed('a, b', 'shop', x, id)"])]
    #[TestWith(["Distributed(default, '', x)", "Distributed(default, '', x)"])]
    #[TestWith(["File('')", "File('')"])]
    public function test_the_database_of_the_connection_in_an_engine(string $engine, string $written): void
    {
        $context = new ServerTextsContext();
        $columns = [clickhouse_column('id', 'UInt64')];
        $context->willWriteTable(clickhouse_table('x', $columns));

        static::assertSame(
            $written,
            new ServerExpressions($context->client())
                ->writtenTable('another_database', clickhouse_table('t', $columns, clickhouse_table_options($engine)))
                ->options
                ->engine,
        );
    }

    public function test_an_error_drops_the_table_and_comes_out_unchanged(): void
    {
        $context = new ServerTextsContext()->willRefuse(43, 'Illegal type.');

        try {
            new ServerExpressions(
                $context->client(),
            )->writtenTable('shop', clickhouse_table('orders', [clickhouse_column('id', 'UInt64')]));
            static::fail('The error did not come out.');
        } catch (QueryException $e) {
            static::assertSame(43, $e->getCode());
            static::assertCount(2, $context->sentStatements());
        }
    }

    public function test_the_first_error_comes_out_when_the_drop_fails_too(): void
    {
        $context = new ServerTextsContext();
        $first = QueryException::cannotConnect('http://localhost', 7, 'CREATE');
        $context->transport->willRefuse($first);
        $context->transport->willRefuse(QueryException::cannotConnect('http://localhost', 28, 'DROP'));

        $this->expectExceptionObject($first);

        new ServerExpressions($context->client())->writtenTable('shop', clickhouse_table('orders', [clickhouse_column(
            'id',
            'UInt64',
        )]));
    }

    public function test_a_target_table_with_a_default_that_uses_a_new_function(): void
    {
        $id = clickhouse_column('id', 'UInt64');
        $same = clickhouse_column('same', 'UInt64', DefaultKind::DEFAULT, 'id + 1');
        $options = clickhouse_table_options(orderBy: ['id']);
        $context = new ServerTextsContext();
        $context
            ->willRefuse(46)
            ->willWriteTable(clickhouse_table(
                'x',
                [clickhouse_column('id', 'UInt64'), $same, clickhouse_column('tax', 'UInt64', comment: 'c')],
                $options,
                'shop',
            ));

        $table = new ServerExpressions($context->client())->writtenTarget(
            'shop',
            clickhouse_table('orders', [$id, $same, clickhouse_column('tax', 'UInt64')], $options, 'shop'),
            clickhouse_table(
                'orders',
                [$id, $same, clickhouse_column('tax', 'UInt64', DefaultKind::DEFAULT, 'new_tax(id)', 'c')],
                $options,
                'shop',
            ),
        );

        static::assertSame('id + 1', $table->column('same')->defaultExpression);
        static::assertSame('new_tax(id)', $table->column('tax')->defaultExpression);
        static::assertSame(DefaultKind::DEFAULT, $table->column('tax')->defaultKind);
        static::assertSame('c', $table->column('tax')->comment);
        static::assertSame(
            "CREATE TABLE `shop`.`flow_diff_X` (`id` UInt64, `same` UInt64 DEFAULT id + 1, `tax` UInt64 COMMENT 'c') ENGINE = MergeTree ORDER BY (id)",
            $context->sentStatements()[2],
        );
    }

    #[TestWith([43, 1])]
    #[TestWith([46, 2])]
    public function test_a_target_table_that_the_server_refuses_for_another_reason(int $code, int $attempts): void
    {
        $context = new ServerTextsContext()
            ->willRefuse($code)
            ->willRefuse($code);
        $table = clickhouse_table('orders', [clickhouse_column('id', 'UInt64')], database: 'shop');

        try {
            new ServerExpressions($context->client())->writtenTarget('shop', $table, $table);
            static::fail('The error did not come out.');
        } catch (QueryException $e) {
            static::assertSame($code, $e->getCode());
            static::assertCount($attempts * 2, $context->sentStatements());
        }
    }

    public function test_two_calls_use_two_names(): void
    {
        $context = new ServerTextsContext();
        $context->willWriteView('SELECT 1')->willWriteView('SELECT 1');

        static::assertTrue(new ServerExpressions($context->client())->isEqualView(
            clickhouse_view('v', 'select 1', 'shop'),
            clickhouse_view('v', 'SELECT  1', 'shop'),
        ));

        $names = [];
        preg_match_all(
            '/flow_diff_[0-9a-f]{16}\b/',
            implode("\n", array_column($context->transport->queries, 'sql')),
            $names,
        );
        static::assertCount(4, $names[0]);
        static::assertCount(2, array_unique($names[0]));

        foreach ($names[0] as $name) {
            static::assertMatchesRegularExpression('/' . ClientCatalogProvider::COMPARATOR_NAME_PATTERN . '/D', $name);
        }

        static::assertSame(
            [
                'CREATE VIEW `shop`.`flow_diff_X` AS select 1',
                'DROP VIEW IF EXISTS `shop`.`flow_diff_X`',
                'CREATE VIEW `shop`.`flow_diff_X` AS SELECT  1',
                'DROP VIEW IF EXISTS `shop`.`flow_diff_X`',
            ],
            $context->sentStatements(),
        );
    }

    public function test_a_view_with_another_query(): void
    {
        $context = new ServerTextsContext();
        $context->willWriteView('SELECT 1')->willWriteView('SELECT 2');

        static::assertFalse(new ServerExpressions($context->client())->isEqualView(
            clickhouse_view('v', 'SELECT 1', 'shop'),
            clickhouse_view('v', 'SELECT 2', 'shop'),
        ));
    }

    #[TestWith([46])]
    #[TestWith([47])]
    #[TestWith([60])]
    #[TestWith([81])]
    public function test_a_target_query_with_a_name_that_does_not_exist_yet_is_another_query(int $code): void
    {
        $context = new ServerTextsContext();
        $context->willWriteView('SELECT 1')->willRefuse($code);

        static::assertFalse(new ServerExpressions($context->client())->isEqualView(
            clickhouse_view('v', 'SELECT 1', 'shop'),
            clickhouse_view('v', 'SELECT 2', 'shop'),
        ));
    }

    public function test_any_other_error_of_the_target_query_comes_out(): void
    {
        $context = new ServerTextsContext();
        $context->willWriteView('SELECT 1')->willRefuse(62);

        $this->expectException(QueryException::class);
        $this->expectExceptionCode(62);

        new ServerExpressions($context->client())->isEqualView(
            clickhouse_view('v', 'SELECT 1', 'shop'),
            clickhouse_view('v', 'SELECT', 'shop'),
        );
    }

    public function test_a_view_that_the_catalog_cannot_describe_has_the_name_of_the_developer(): void
    {
        $context = new ServerTextsContext()->willWrite([
            'engine' => 'View',
            'engine_full' => '',
            'create_table_query' => 'CREATE VIEW shop.{name} INVENTED AS SELECT 1',
            'sorting_key' => '',
            'primary_key' => '',
            'as_select' => 'SELECT 1',
        ], []);

        $this->expectException(SchemaException::class);
        $this->expectExceptionMessageIs(
            "\"shop.v\" is a view that the catalog cannot describe. Exclude it with clickhouse_exclude_exact('v').",
        );

        new ServerExpressions($context->client())->isEqualView(
            clickhouse_view('v', 'SELECT 1', 'shop'),
            clickhouse_view('v', 'SELECT 2', 'shop'),
        );
    }

    public function test_a_function_that_the_server_does_not_show_has_the_name_of_the_developer(): void
    {
        $context = new ServerTextsContext();
        $context->transport->willSummarize(new QuerySummary(null, 0, 0, 0, 0));
        $context->transport->willStream([], []);
        $context->willDrop();

        $this->expectException(SchemaException::class);
        $this->expectExceptionMessageIs(
            'Function "price" does not exist. Check the name. Only a function made with CREATE FUNCTION can be read.',
        );

        new ServerExpressions($context->client())->isEqualFunction(
            clickhouse_sql_function('price', 'x -> x'),
            clickhouse_sql_function('price', 'x -> x + 1'),
        );
    }

    public function test_a_table_that_the_server_does_not_show_has_the_name_of_the_developer(): void
    {
        $context = new ServerTextsContext();
        $context->transport->willSummarize(new QuerySummary(null, 0, 0, 0, 0));
        $context->transport->willStream([], []);
        $context->willDrop();

        $this->expectException(SchemaException::class);
        $this->expectExceptionMessageIs(
            'Table "shop.orders" does not exist. Check the name and the database of the connection.',
        );

        new ServerExpressions($context->client())->writtenTable('shop', clickhouse_table('orders', [clickhouse_column(
            'id',
            'UInt64',
        )]));
    }

    public function test_a_source_query_that_the_server_refuses(): void
    {
        $context = new ServerTextsContext()->willRefuse(60, 'No table a.');

        $this->expectException(SchemaException::class);
        $this->expectExceptionMessageIs(
            'Flow cannot compare view "shop.v", because the server refuses its present query. Repair or drop the view first. ClickHouse refused the query (code 60): No table a. Query: CREATE',
        );

        new ServerExpressions($context->client())->isEqualView(
            clickhouse_view('v', 'SELECT 1 FROM a', 'shop'),
            clickhouse_view('v', 'SELECT 2', 'shop'),
        );
    }

    public function test_a_lost_connection_is_no_broken_view(): void
    {
        $context = new ServerTextsContext();
        $lost = QueryException::cannotConnect('http://localhost', 7, 'CREATE');
        $context->transport->willRefuse($lost);
        $context->willDrop();

        $this->expectExceptionObject($lost);

        new ServerExpressions($context->client())->isEqualView(
            clickhouse_view('v', 'SELECT 1', 'shop'),
            clickhouse_view('v', 'SELECT 2', 'shop'),
        );
    }

    #[TestWith(['(x) -> x', '(x) -> x', true])]
    #[TestWith(['(x) -> x', '(x) -> (x + 1)', false])]
    public function test_a_function(string $sourceText, string $targetText, bool $isEqual): void
    {
        $context = new ServerTextsContext();
        $context->willWriteFunction($sourceText)->willWriteFunction($targetText);

        static::assertSame($isEqual, new ServerExpressions($context->client())->isEqualFunction(
            clickhouse_sql_function('f', 'x->x'),
            clickhouse_sql_function('f', 'x -> x'),
        ));
        static::assertSame(
            [
                'CREATE FUNCTION `flow_diff_X` AS x->x',
                'DROP FUNCTION IF EXISTS `flow_diff_X`',
                'CREATE FUNCTION `flow_diff_X` AS x -> x',
                'DROP FUNCTION IF EXISTS `flow_diff_X`',
            ],
            $context->sentStatements(),
        );
    }

    public function test_without_the_right_to_create_a_function(): void
    {
        $context = new ServerTextsContext()->willRefuse(497);

        $this->expectException(SchemaException::class);
        $this->expectExceptionMessageIs(
            'Flow cannot compare function "price": the user "app" has no right to create a function (code 497), and the server must write both texts to compare them. Grant CREATE FUNCTION and DROP FUNCTION, or exclude the function.',
        );

        new ServerExpressions($context->client())->isEqualFunction(
            clickhouse_sql_function('price', 'x->x'),
            clickhouse_sql_function('price', 'x -> x'),
        );
    }

    public function test_without_the_right_to_create_a_table(): void
    {
        $context = new ServerTextsContext()->willRefuse(497);

        $this->expectException(SchemaException::class);
        $this->expectExceptionMessageIs(
            'Flow cannot compare table "shop.orders": the user "app" has no right to create a table (code 497), and the server must write both texts to compare them. Grant CREATE TABLE and DROP TABLE, or exclude the table.',
        );

        new ServerExpressions($context->client())->writtenTable('shop', clickhouse_table('orders', [clickhouse_column(
            'id',
            'UInt64',
        )]));
    }

    public function test_a_table_that_the_server_gives_back_as_a_view(): void
    {
        $context = new ServerTextsContext()->willWriteView('SELECT 1');

        $this->expectException(SchemaException::class);
        $this->expectExceptionMessageIs(
            '"shop.orders" is a View, not a table. Read it with clickhouse_client_catalog_provider().',
        );

        new ServerExpressions($context->client())->writtenTable('shop', clickhouse_table('orders', [clickhouse_column(
            'id',
            'UInt64',
        )]));
    }

    public function test_without_the_right_to_create_a_view(): void
    {
        $context = new ServerTextsContext()->willRefuse(497);

        $this->expectException(SchemaException::class);
        $this->expectExceptionMessageIsOrContains('Grant CREATE VIEW and DROP VIEW, or exclude the view.');

        new ServerExpressions($context->client())->isEqualView(
            clickhouse_view('v', 'SELECT 1', 'shop'),
            clickhouse_view('v', 'SELECT 2', 'shop'),
        );
    }
}
