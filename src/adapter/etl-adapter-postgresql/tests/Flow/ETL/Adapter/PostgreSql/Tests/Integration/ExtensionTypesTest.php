<?php

declare(strict_types=1);

namespace Flow\ETL\Adapter\PostgreSql\Tests\Integration;

use Flow\ETL\Adapter\PostgreSql\IO\Loader\Operation;
use Flow\ETL\Adapter\PostgreSql\Tests\Fixtures\Converter\MoneyAsFloatConverter;
use Flow\ETL\Adapter\PostgreSql\Tests\Fixtures\Converter\Mood;
use Flow\ETL\Adapter\PostgreSql\Tests\Fixtures\Converter\MoodConverter;
use Flow\ETL\Adapter\PostgreSql\Tests\Fixtures\Converter\PointConverter;
use Flow\ETL\Adapter\PostgreSql\Tests\IntegrationTestCase;
use Flow\PostgreSql\Client\Types\Converter\StringConverter;
use Flow\PostgreSql\QueryBuilder\Schema\ColumnType;
use Flow\PostgreSql\QueryBuilder\Schema\Grant\TablePrivilege;
use Flow\PostgreSql\Tests\Fixtures\Converter\MarkedTextConverter;
use PHPUnit\Framework\Attributes\RequiresFunction;
use PHPUnit\Framework\Attributes\TestWith;

use function Flow\ETL\Adapter\PostgreSql\from_pgsql_cursor;
use function Flow\ETL\Adapter\PostgreSql\from_pgsql_key_set;
use function Flow\ETL\Adapter\PostgreSql\from_pgsql_limit_offset;
use function Flow\ETL\Adapter\PostgreSql\from_pgsql_stream;
use function Flow\ETL\Adapter\PostgreSql\pgsql_pagination_key_asc;
use function Flow\ETL\Adapter\PostgreSql\pgsql_pagination_key_set;
use function Flow\ETL\Adapter\PostgreSql\pgsql_table_to_flow_schema;
use function Flow\ETL\Adapter\PostgreSql\pgsql_update_options;
use function Flow\ETL\Adapter\PostgreSql\to_pgsql_table;
use function Flow\ETL\DSL\definition_from_type;
use function Flow\ETL\DSL\df;
use function Flow\ETL\DSL\float_schema;
use function Flow\ETL\DSL\from_array;
use function Flow\ETL\DSL\int_schema;
use function Flow\ETL\DSL\map_schema;
use function Flow\ETL\DSL\schema;
use function Flow\ETL\DSL\str_schema;
use function Flow\PostgreSql\DSL\asc;
use function Flow\PostgreSql\DSL\client_catalog_provider;
use function Flow\PostgreSql\DSL\col;
use function Flow\PostgreSql\DSL\column;
use function Flow\PostgreSql\DSL\column_type_integer;
use function Flow\PostgreSql\DSL\column_type_text;
use function Flow\PostgreSql\DSL\create;
use function Flow\PostgreSql\DSL\eq;
use function Flow\PostgreSql\DSL\grant;
use function Flow\PostgreSql\DSL\insert;
use function Flow\PostgreSql\DSL\literal;
use function Flow\PostgreSql\DSL\reset_role;
use function Flow\PostgreSql\DSL\select;
use function Flow\PostgreSql\DSL\set_role;
use function Flow\PostgreSql\DSL\star;
use function Flow\PostgreSql\DSL\table;
use function Flow\Types\DSL\type_enum;
use function Flow\Types\DSL\type_float;
use function Flow\Types\DSL\type_list;
use function Flow\Types\DSL\type_map;
use function Flow\Types\DSL\type_optional;
use function Flow\Types\DSL\type_string;

final class ExtensionTypesTest extends IntegrationTestCase
{
    protected function setUp(): void
    {
        parent::setUp();

        $this->client->execute(create()->extension('hstore')->ifNotExists());
        $this->client->execute(create()->extension('citext')->ifNotExists());
        $this->client->execute(create()->extension('ltree')->ifNotExists());
        $this->client->execute(create()->enumType('mood')->labels('happy', 'sad'));
        $this->client->execute(
            create()
                ->table('flow_extension_types')
                ->column(column('id', column_type_integer())->notNull())
                ->column(column('tags', ColumnType::custom('hstore')))
                ->column(column('label', ColumnType::custom('citext')))
                ->column(column('mood', ColumnType::custom('mood'))),
        );
        $this->client->execute(
            insert()
                ->into('flow_extension_types')
                ->columns('id', 'tags', 'label', 'mood')
                ->values(literal(1), literal('"a"=>"1"'), literal('Flow'), literal('happy')),
        );

        $this->client->converters()->register(new MoodConverter());
    }

    protected function tearDown(): void
    {
        $this->client->converters()->unregister('mood');
        $this->client->converters()->unregister('point');
        $this->client->converters()->register(new StringConverter($this->client->converters(), 'money'));

        parent::tearDown();
    }

    #[RequiresFunction('pg_set_chunked_rows_size')]
    public function test_every_extractor_gives_the_flow_types_and_the_values_of_the_converters(): void
    {
        $query = select(star())->from(table('flow_extension_types'));
        $ordered = select(star())->from(table('flow_extension_types'))->orderBy(asc(col('id')));

        foreach ([
            from_pgsql_stream($this->client, $query),
            from_pgsql_cursor($this->client, $query),
            from_pgsql_limit_offset($this->client, $ordered),
            from_pgsql_key_set($this->client, $query, pgsql_pagination_key_set(pgsql_pagination_key_asc('id'))),
        ] as $extractor) {
            static::assertEquals(
                schema(
                    int_schema('id', nullable: true),
                    definition_from_type('tags', type_map(type_string(), type_optional(type_string())), nullable: true),
                    definition_from_type('label', type_string(), nullable: true),
                    definition_from_type('mood', type_enum(Mood::class), nullable: true),
                ),
                $extractor->schema(),
                $extractor::class,
            );
            static::assertSame(
                [['id' => 1, 'tags' => ['a' => '1'], 'label' => 'Flow', 'mood' => Mood::HAPPY]],
                df()->read($extractor)->fetch()->toArray(),
                $extractor::class,
            );
        }
    }

    public function test_a_converter_of_a_type_that_flow_knows_by_name_gives_the_flow_type_and_the_values(): void
    {
        $this->client->execute(
            create()
                ->table('flow_named_types')
                ->column(column('price', ColumnType::custom('money')))
                ->column(column('place', ColumnType::custom('point'))),
        );
        $this->client->execute(
            insert()->into('flow_named_types')->columns('price', 'place')->values(literal('12.50'), literal('(1,2)')),
        );
        $this->client->converters()->register(new MoneyAsFloatConverter());
        $this->client->converters()->register(new PointConverter());

        $schema = schema(
            float_schema('price', nullable: true),
            definition_from_type('place', type_list(type_float()), nullable: true),
        );
        $extractor = from_pgsql_cursor($this->client, select(star())->from(table('flow_named_types')));

        static::assertEquals($schema, $extractor->schema());
        static::assertSame([['price' => 12.5, 'place' => [1.0, 2.0]]], df()->read($extractor)->fetch()->toArray());
        static::assertEquals($schema, pgsql_table_to_flow_schema(
            client_catalog_provider($this->client, ['public'])->get()->get('public')->table('flow_named_types'),
            $this->client->converters(),
        ));
    }

    public function test_the_loader_writes_each_map_column_with_the_converter_of_its_table_column(): void
    {
        $this->client->execute(
            create()
                ->table('flow_map_types')
                ->column(column('id', column_type_integer())->primaryKey())
                ->column(column('tags', ColumnType::custom('hstore')))
                ->column(column('meta', ColumnType::jsonb())),
        );
        $map = type_map(type_string(), type_string());
        $schema = schema(int_schema('id'), map_schema('tags', $map), map_schema('meta', $map));
        $query = select(star())->from(table('flow_map_types'))->orderBy(asc(col('id')));

        df()
            ->read(from_array([
                ['id' => 1, 'tags' => ['a' => '1'], 'meta' => ['b' => '2']],
                ['id' => 2, 'tags' => ['c' => '3'], 'meta' => ['d' => '4']],
            ], $schema))
            ->write(to_pgsql_table($this->client, 'flow_map_types'))
            ->run();

        static::assertSame(
            [
                ['id' => 1, 'tags' => ['a' => '1'], 'meta' => '{"b": "2"}'],
                ['id' => 2, 'tags' => ['c' => '3'], 'meta' => '{"d": "4"}'],
            ],
            $this->client->fetchAll($query),
        );

        df()
            ->read(from_array([['id' => 2, 'tags' => ['x' => '9'], 'meta' => ['y' => '8']]], $schema))
            ->write(
                to_pgsql_table($this->client, 'flow_map_types')
                    ->withOperation(Operation::UPDATE)
                    ->withUpdateOptions(pgsql_update_options(['id'])),
            )
            ->run();

        static::assertSame(
            [
                ['id' => 1, 'tags' => ['a' => '1'], 'meta' => '{"b": "2"}'],
                ['id' => 2, 'tags' => ['x' => '9'], 'meta' => '{"y": "8"}'],
            ],
            $this->client->fetchAll($query),
        );
    }

    #[RequiresFunction('pg_set_chunked_rows_size')]
    public function test_extension_types_are_written_and_read_with_the_default_converters(): void
    {
        $this->client->execute(
            create()
                ->table('flow_default_types')
                ->column(column('tags', ColumnType::custom('hstore')))
                ->column(column('label', ColumnType::custom('citext')))
                ->column(column('path', ColumnType::custom('ltree')))
                ->column(column('tag_list', ColumnType::array(ColumnType::custom('hstore'))))
                ->column(column('labels', ColumnType::array(ColumnType::custom('citext')))),
        );
        $map = type_map(type_string(), type_optional(type_string()));
        $schema = schema(
            definition_from_type('tags', $map, nullable: true),
            definition_from_type('label', type_string(), nullable: true),
            definition_from_type('path', type_string(), nullable: true),
            definition_from_type('tag_list', type_list(type_optional($map)), nullable: true),
            definition_from_type('labels', type_list(type_optional(type_string())), nullable: true),
        );
        $rows = [
            [
                'tags' => [1 => 'x', 'n' => null, -1 => 'y', 'a"b' => 'c\\d'],
                'label' => 'Flow',
                'path' => 'a.b.c',
                'tag_list' => [[7 => 'z', 'a' => '1', 'n' => null], null, []],
                'labels' => ['Foo', 'b,c', 'NULL', null],
            ],
            ['tags' => [0 => 'x', 1 => 'y'], 'label' => null, 'path' => null, 'tag_list' => null, 'labels' => []],
            ['tags' => null, 'label' => null, 'path' => null, 'tag_list' => null, 'labels' => []],
        ];

        df()->read(from_array($rows, $schema))->write(to_pgsql_table($this->client, 'flow_default_types'))->run();

        $extractor = from_pgsql_stream($this->client, select(star())->from(table('flow_default_types')));

        static::assertEquals($schema, $extractor->schema());
        static::assertSame($rows, df()->read($extractor)->fetch()->toArray());
        static::assertEquals(
            $schema,
            pgsql_table_to_flow_schema(
                client_catalog_provider($this->client, ['public'])->get()->get('public')->table('flow_default_types'),
            ),
        );
    }

    public function test_the_loader_writes_a_string_column_into_an_hstore_column(): void
    {
        df()
            ->read(from_array([['id' => 2, 'tags' => '"a"=>"1"']], schema(int_schema('id'), str_schema('tags'))))
            ->write(to_pgsql_table($this->client, 'flow_extension_types'))
            ->run();

        static::assertSame(
            ['a' => '1'],
            $this->client->fetchScalar(
                select(col('tags'))->from(table('flow_extension_types'))->where(eq(col('id'), literal(2))),
            ),
        );
    }

    public function test_the_loader_needs_no_select_privilege_on_a_schema_qualified_table(): void
    {
        $this->client->execute(create()->role('flow_write_only'));
        $this->client->execute(create()->schema('Flow Types')->authorization('flow_write_only'));
        $this->client->execute(
            create()
                ->table('Prices', 'Flow Types')
                ->column(column('id', column_type_integer()))
                ->column(column('price', ColumnType::custom('money'))),
        );
        $this->client->execute(grant(TablePrivilege::INSERT)->onTable('"Flow Types"."Prices"')->to('flow_write_only'));
        $this->client->converters()->register(new MoneyAsFloatConverter());
        $this->client->execute(set_role('flow_write_only'));

        df()
            ->read(from_array([['id' => 1, 'price' => 12.5]], schema(int_schema('id'), float_schema('price'))))
            ->write(to_pgsql_table($this->client, '"Flow Types"."Prices"'))
            ->run();

        $this->client->execute(reset_role());

        static::assertSame(
            [['id' => 1, 'price' => 12.5]],
            $this->client->fetchAll(select(star())->from(table('Prices', 'Flow Types'))),
        );
    }

    public function test_the_loader_writes_domain_columns_with_the_converter_of_their_final_base_type(): void
    {
        $this->client->execute(create()->domain('flow_tags')->as(ColumnType::custom('hstore')));
        $this->client->execute(create()->domain('flow_item_tags')->as(ColumnType::custom('flow_tags')));
        $this->client->execute(
            create()
                ->table('flow_domain_types')
                ->column(column('tags', ColumnType::custom('flow_tags')))
                ->column(column('item_tags', ColumnType::custom('flow_item_tags'))),
        );
        $map = type_map(type_string(), type_string());

        df()
            ->read(from_array(
                [['tags' => ['a' => '1'], 'item_tags' => ['b' => '2']]],
                schema(map_schema('tags', $map), map_schema('item_tags', $map)),
            ))
            ->write(to_pgsql_table($this->client, 'flow_domain_types'))
            ->run();

        static::assertSame(
            [['tags' => ['a' => '1'], 'item_tags' => ['b' => '2']]],
            $this->client->fetchAll(select(star())->from(table('flow_domain_types'))),
        );
    }

    #[TestWith([true])]
    #[TestWith([false])]
    public function test_an_update_by_a_text_key_matches_its_row_with_a_converter_for_text(bool $registeredFirst): void
    {
        $client = $this->autoCommitClient;
        $client->beginTransaction();

        try {
            $client->execute(
                create()
                    ->table('flow_text_types')
                    ->column(column('id', column_type_text()))
                    ->column(column('name', column_type_text())),
            );
            $client->execute(
                insert()->into('flow_text_types')->columns('id', 'name')->values(literal('<1>'), literal('<old>')),
            );

            if ($registeredFirst) {
                $client->converters()->register(new MarkedTextConverter($client->converters()));
            }

            $loader = to_pgsql_table($client, 'flow_text_types')
                ->withOperation(Operation::UPDATE)
                ->withUpdateOptions(pgsql_update_options(['id']));

            if (!$registeredFirst) {
                $client->converters()->register(new MarkedTextConverter($client->converters()));
            }

            df()
                ->read(from_array([['id' => '1', 'name' => 'new']]))
                ->write($loader)
                ->run();

            $client->converters()->unregister('text');

            static::assertSame(
                [['id' => '<1>', 'name' => '<new>']],
                $client->fetchAll(select(star())->from(table('flow_text_types'))),
            );
        } finally {
            $client->rollBack();
        }
    }

    public function test_the_catalog_route_gives_the_flow_types_of_the_converters(): void
    {
        static::assertEquals(
            schema(
                int_schema('id'),
                definition_from_type('tags', type_map(type_string(), type_optional(type_string())), nullable: true),
                definition_from_type('label', type_string(), nullable: true),
                definition_from_type('mood', type_enum(Mood::class), nullable: true),
            ),
            pgsql_table_to_flow_schema(
                client_catalog_provider($this->client, ['public'])->get()->get('public')->table('flow_extension_types'),
                $this->client->converters(),
            ),
        );
    }
}
