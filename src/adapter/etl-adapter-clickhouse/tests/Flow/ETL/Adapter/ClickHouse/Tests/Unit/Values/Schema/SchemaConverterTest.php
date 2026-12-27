<?php

declare(strict_types=1);

namespace Flow\ETL\Adapter\ClickHouse\Tests\Unit\Values\Schema;

use Flow\ClickHouse\Exception\TypeMappingException;
use Flow\ClickHouse\Schema\DefaultKind;
use Flow\ClickHouse\Schema\TypesMap;
use Flow\ETL\Adapter\ClickHouse\Values\Schema\ClickHouseMetadata;
use Flow\ETL\Adapter\ClickHouse\Values\Schema\SchemaConverter;
use Flow\ETL\Foundation\Exception\InvalidArgumentException;
use Flow\ETL\Foundation\Exception\RuntimeException;
use Flow\ETL\Values\Schema\Definition;
use Flow\ETL\Values\Schema\Metadata;
use Flow\Types\Type\Logical\DateType;
use Generator;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\Attributes\TestWith;
use PHPUnit\Framework\TestCase;

use function Flow\ClickHouse\DSL\clickhouse_column;
use function Flow\ClickHouse\DSL\clickhouse_table;
use function Flow\ClickHouse\DSL\clickhouse_table_options;
use function Flow\ETL\Adapter\ClickHouse\clickhouse_table_to_flow_schema;
use function Flow\ETL\Adapter\ClickHouse\to_clickhouse_schema_table;
use function Flow\ETL\DSL\bool_schema;
use function Flow\ETL\DSL\date_schema;
use function Flow\ETL\DSL\datetime_schema;
use function Flow\ETL\DSL\definition_from_type;
use function Flow\ETL\DSL\enum_schema;
use function Flow\ETL\DSL\float_schema;
use function Flow\ETL\DSL\html_element_schema;
use function Flow\ETL\DSL\html_schema;
use function Flow\ETL\DSL\int_schema;
use function Flow\ETL\DSL\json_schema;
use function Flow\ETL\DSL\list_schema;
use function Flow\ETL\DSL\map_schema;
use function Flow\ETL\DSL\null_schema;
use function Flow\ETL\DSL\schema;
use function Flow\ETL\DSL\str_schema;
use function Flow\ETL\DSL\structure_schema;
use function Flow\ETL\DSL\time_schema;
use function Flow\ETL\DSL\time_zone_schema;
use function Flow\ETL\DSL\uuid_schema;
use function Flow\ETL\DSL\xml_element_schema;
use function Flow\ETL\DSL\xml_schema;
use function Flow\Types\DSL\structure_element;
use function Flow\Types\DSL\type_integer;
use function Flow\Types\DSL\type_json;
use function Flow\Types\DSL\type_list;
use function Flow\Types\DSL\type_map;
use function Flow\Types\DSL\type_numeric_string;
use function Flow\Types\DSL\type_string;
use function Flow\Types\DSL\type_structure;
use function implode;

final class SchemaConverterTest extends TestCase
{
    /**
     * @return Generator<string, array{Metadata, DefaultKind, ?string}>
     */
    public static function default_kinds(): Generator
    {
        yield 'alias' => [ClickHouseMetadata::alias('id + 1'), DefaultKind::ALIAS, 'id + 1'];
        yield 'default' => [ClickHouseMetadata::default("'new'"), DefaultKind::DEFAULT, "'new'"];
        yield 'ephemeral' => [ClickHouseMetadata::ephemeral("'new'"), DefaultKind::EPHEMERAL, "'new'"];
        yield 'ephemeral without an expression' => [ClickHouseMetadata::ephemeral(), DefaultKind::EPHEMERAL, null];
        yield 'materialized' => [
            ClickHouseMetadata::materialized('upper(raw)'),
            DefaultKind::MATERIALIZED,
            'upper(raw)',
        ];
    }

    /**
     * @return Generator<string, array{Definition<mixed>, string}>
     */
    public static function definitions(): Generator
    {
        foreach ([false, true] as $nullable) {
            $prefix = $nullable ? 'nullable ' : '';

            foreach ([
                'integer' => [int_schema('c', $nullable), 'Int64'],
                'float' => [float_schema('c', $nullable), 'Float64'],
                'boolean' => [bool_schema('c', $nullable), 'Bool'],
                'string' => [str_schema('c', $nullable), 'String'],
                'enum' => [enum_schema('c', DefaultKind::class, $nullable), 'String'],
                'time zone' => [time_zone_schema('c', $nullable), 'String'],
                'xml' => [xml_schema('c', $nullable), 'String'],
                'xml element' => [xml_element_schema('c', $nullable), 'String'],
                'html' => [html_schema('c', $nullable), 'String'],
                'html element' => [html_element_schema('c', $nullable), 'String'],
                'json' => [json_schema('c', $nullable), 'String'],
                'uuid' => [uuid_schema('c', $nullable), 'UUID'],
                'date' => [date_schema('c', $nullable), 'Date32'],
                'datetime' => [
                    datetime_schema('c', $nullable, zone: 'Europe/Warsaw'),
                    "DateTime64(6, 'Europe/Warsaw')",
                ],
                'time' => [time_schema('c', $nullable), 'Time64(6)'],
                'numeric string' => [
                    definition_from_type(
                        'c',
                        type_numeric_string(),
                        $nullable,
                        ClickHouseMetadata::precision(18)->merge(ClickHouseMetadata::scale(2)),
                    ),
                    'Decimal(18, 2)',
                ],
                'numeric string without a scale' => [
                    definition_from_type('c', type_numeric_string(), $nullable, ClickHouseMetadata::precision(18)),
                    'Decimal(18, 0)',
                ],
            ] as $name => [$definition, $type]) {
                yield $prefix . $name => [$definition, $nullable ? 'Nullable(' . $type . ')' : $type];
            }
        }

        yield 'list' => [list_schema('c', type_list(type_integer())), 'Array(Int64)'];
        yield 'map' => [map_schema('c', type_map(type_string(), type_integer())), 'Map(String, Int64)'];
        yield 'structure' => [structure_schema('c', type_structure(['a' => type_string()])), 'Tuple(a String)'];
    }

    /**
     * @return Generator<string, array{Definition<mixed>, string}>
     */
    public static function definitions_without_a_clickhouse_type(): Generator
    {
        yield 'numeric string' => [
            definition_from_type('c', type_numeric_string()),
            'Column "c": Flow type "numeric-string" needs a precision in ClickHouse. '
                . "Give it a type in TypesMap: new TypesMap(clickHouseTypes: [NumericStringType::class => 'Decimal(18, 2)']), or 'String'.",
        ];
        yield 'nullable list' => [
            list_schema('c', type_list(type_string()), true),
            'Column "c": Flow type "?list<string>" is nullable. ClickHouse has no nullable form of the type "Array(String)". '
                . 'Make the column not nullable, or use another ClickHouse type.',
        ];
        yield 'datetime with an offset zone' => [
            datetime_schema('c', zone: '+02:00'),
            'Column "c": A datetime of Flow has the offset "+02:00" as its time zone, and ClickHouse knows only named zones. '
                . 'Use a named zone, for example "Europe/Warsaw" or "UTC".',
        ];
        yield 'optional field' => [
            structure_schema('c', type_structure(['note' => structure_element('note', type_string(), true)])),
            'Column "c": Flow type "structure{note?: string}" has the optional field "note", and a ClickHouse Tuple has all fields. '
                . 'Make the field a nullable one.',
        ];
        yield 'null' => [
            null_schema('c'),
            'Column "c": Flow type "null" has no ClickHouse type. '
                . "Give the class of the Flow type one in TypesMap: new TypesMap(clickHouseTypes: [<class> => 'String']).",
        ];
    }

    /**
     * @return Generator<string, array{Definition<mixed>, string}>
     */
    public static function refused_definitions(): Generator
    {
        yield 'scale without a precision' => [
            definition_from_type('c', type_numeric_string(), metadata: ClickHouseMetadata::scale(2)),
            'Column "c" has a scale and no precision. Add ClickHouseMetadata::precision().',
        ];
        yield 'precision of an integer' => [
            int_schema('c', metadata: ClickHouseMetadata::precision(18)),
            'Column "c" has a precision or a scale, but its Flow type is "integer". Only a numeric string becomes a Decimal.',
        ];
        yield 'two default kinds' => [
            int_schema('c', metadata: ClickHouseMetadata::default('1')->merge(ClickHouseMetadata::alias('id'))),
            'Column "c" has more than one default kind: ALIAS, DEFAULT. ClickHouse allows one.',
        ];
        yield 'nullable with a type that is not' => [
            str_schema('c', true, ClickHouseMetadata::type('FixedString(3)')),
            'Column "c" is nullable, but its ClickHouse type "FixedString(3)" is not. Write Nullable(FixedString(3)).',
        ];
        yield 'nullable with a LowCardinality type that is not' => [
            str_schema('c', true, ClickHouseMetadata::type('LowCardinality(String)')),
            'Column "c" is nullable, but its ClickHouse type "LowCardinality(String)" is not. '
                . 'Write LowCardinality(Nullable(String)).',
        ];
        yield 'nullable with an aggregate type that is not' => [
            str_schema('c', true, ClickHouseMetadata::type('SimpleAggregateFunction(any, String)')),
            'Column "c" is nullable, but its ClickHouse type "SimpleAggregateFunction(any, String)" is not. '
                . 'Write SimpleAggregateFunction(any, Nullable(String)).',
        ];

        foreach (['Array(String)', 'AggregateFunction(sum, UInt64)', 'Nested(a String)', 'Point', 'Ring'] as $type) {
            yield 'nullable with the type ' . $type => [
                json_schema('c', true, ClickHouseMetadata::type($type)),
                'Column "c" is nullable. ClickHouse has no nullable form of the type "'
                    . $type
                    . '". Make the column not nullable, or use another ClickHouse type.',
            ];
        }

        yield 'not nullable with a nullable type' => [
            str_schema('c', metadata: ClickHouseMetadata::type('LowCardinality(Nullable(String))')),
            'Column "c" is not nullable, but its ClickHouse type "LowCardinality(Nullable(String))" is. '
                . 'Write the type without Nullable, or make the column nullable.',
        ];
    }

    /**
     * @param Definition<mixed> $definition
     */
    #[DataProvider('definitions')]
    public function test_column_type(Definition $definition, string $type): void
    {
        static::assertSame($type, to_clickhouse_schema_table(schema($definition), 'orders')->column('c')->type);
    }

    /**
     * @param Definition<mixed> $definition
     */
    #[DataProvider('definitions_without_a_clickhouse_type')]
    public function test_column_without_a_clickhouse_type(Definition $definition, string $message): void
    {
        $this->expectException(TypeMappingException::class);
        $this->expectExceptionMessageIsOrContains($message);

        to_clickhouse_schema_table(schema($definition), 'orders');
    }

    /**
     * @param Definition<mixed> $definition
     */
    #[DataProvider('refused_definitions')]
    public function test_refused_column(Definition $definition, string $message): void
    {
        $this->expectExceptionObject(new InvalidArgumentException($message));

        to_clickhouse_schema_table(schema($definition), 'orders');
    }

    #[TestWith([null, 'Nullable(String)', 'String'])]
    #[TestWith([
        'LowCardinality(Nullable(String))',
        'LowCardinality(Nullable(String))',
        'LowCardinality(Nullable(String))',
    ])]
    public function test_type_of_a_nullable_column_and_of_a_nullable_key_column(
        ?string $metadata,
        string $type,
        string $keyType,
    ): void {
        $definition = str_schema('c', true, $metadata === null ? null : ClickHouseMetadata::type($metadata));

        static::assertSame($type, new SchemaConverter()->toClickHouseType($definition));
        static::assertSame($keyType, new SchemaConverter()->toClickHouseKeyType($definition));
    }

    #[TestWith(['Dynamic', true])]
    #[TestWith(['Dynamic', false])]
    #[TestWith(['Variant(String, UInt8)', true])]
    #[TestWith(['Variant(String, UInt8)', false])]
    #[TestWith(['SimpleAggregateFunction(any,Nullable(String))', true])]
    public function test_type_that_holds_null_as_it_is(string $type, bool $nullable): void
    {
        static::assertSame(
            $type,
            new SchemaConverter()->toClickHouseType(str_schema('c', $nullable, ClickHouseMetadata::type($type))),
        );
    }

    public function test_key_type_that_is_not_nullable_for_a_nullable_column(): void
    {
        static::assertSame(
            'UInt64',
            new SchemaConverter()->toClickHouseKeyType(int_schema('c', true, ClickHouseMetadata::type('UInt64'))),
        );
    }

    public function test_an_empty_schema(): void
    {
        $this->expectExceptionObject(
            new RuntimeException(
                'Cannot convert an empty Flow schema to a ClickHouse table: at least one column is required.',
            ),
        );

        to_clickhouse_schema_table(schema(), 'orders');
    }

    public function test_type_of_the_metadata_is_used_as_it_is(): void
    {
        $table = to_clickhouse_schema_table(
            schema(
                int_schema('id', metadata: ClickHouseMetadata::type('UInt64')),
                str_schema('status', true, ClickHouseMetadata::type('LowCardinality(Nullable(String))')),
                str_schema('last', true, ClickHouseMetadata::type('SimpleAggregateFunction(any, Nullable(String))')),
            ),
            'orders',
        );

        static::assertSame('UInt64', $table->column('id')->type);
        static::assertSame('LowCardinality(Nullable(String))', $table->column('status')->type);
        static::assertSame('SimpleAggregateFunction(any, Nullable(String))', $table->column('last')->type);
    }

    public function test_types_map(): void
    {
        $map = new TypesMap(['JSON' => type_json()], [DateType::class => 'Date']);
        $table = to_clickhouse_schema_table(schema(date_schema('day')), 'orders', 'shop', $map);

        static::assertSame('shop', $table->database);
        static::assertSame('Date', $table->column('day')->type);
        static::assertEquals(
            schema(json_schema('data', metadata: ClickHouseMetadata::type('JSON')), date_schema('day')),
            clickhouse_table_to_flow_schema(clickhouse_table('orders', [
                clickhouse_column('data', 'JSON'),
                clickhouse_column('day', 'Date'),
            ]), $map),
        );
    }

    #[DataProvider('default_kinds')]
    public function test_default_kind(Metadata $metadata, DefaultKind $kind, ?string $expression): void
    {
        $schema = schema(str_schema('c', metadata: $metadata));
        $table = to_clickhouse_schema_table($schema, 'orders');

        static::assertSame($kind, $table->column('c')->defaultKind);
        static::assertSame($expression, $table->column('c')->defaultExpression);
        static::assertEquals($schema, clickhouse_table_to_flow_schema($table));
    }

    public function test_codec_comment_and_ttl(): void
    {
        $schema = schema(str_schema(
            'c',
            metadata: ClickHouseMetadata::codec('ZSTD(1)')
                ->merge(ClickHouseMetadata::comment('a note'))
                ->merge(ClickHouseMetadata::ttl('day + toIntervalDay(1)')),
        ));
        $table = to_clickhouse_schema_table($schema, 'orders');

        static::assertSame('ZSTD(1)', $table->column('c')->codec);
        static::assertSame('a note', $table->column('c')->comment);
        static::assertSame('day + toIntervalDay(1)', $table->column('c')->ttl);
        static::assertEquals($schema, clickhouse_table_to_flow_schema($table));
    }

    public function test_keys_by_position(): void
    {
        $options = to_clickhouse_schema_table(
            schema(
                int_schema('a', metadata: ClickHouseMetadata::sortingKey(2)),
                int_schema('b', metadata: ClickHouseMetadata::sortingKey(1)->merge(ClickHouseMetadata::primaryKey(1))),
                int_schema('c', metadata: ClickHouseMetadata::sortingKey(0)->merge(ClickHouseMetadata::primaryKey(0))),
            ),
            'orders',
        )->options;

        static::assertSame(['c', 'b', 'a'], $options->orderBy);
        static::assertSame(['c', 'b'], $options->primaryKey);
    }

    public function test_keys_without_a_position_have_the_order_of_the_schema(): void
    {
        static::assertSame(
            ['z', 'a'],
            to_clickhouse_schema_table(
                schema(
                    int_schema('z', metadata: ClickHouseMetadata::sortingKey()),
                    int_schema('a', metadata: ClickHouseMetadata::sortingKey()),
                ),
                'orders',
            )->options->orderBy,
        );
    }

    public function test_primary_key_without_a_sorting_key(): void
    {
        $options = to_clickhouse_schema_table(
            schema(int_schema('id', metadata: ClickHouseMetadata::primaryKey())),
            'orders',
        )->options;

        static::assertSame([], $options->orderBy);
        static::assertSame(['id'], $options->primaryKey);
    }

    #[TestWith(['a b', '`a b`'])]
    #[TestWith(['true', '`true`'])]
    #[TestWith(['From', '`From`'])]
    #[TestWith(['day_1', 'day_1'])]
    public function test_key_column_whose_name_needs_quotes(string $name, string $key): void
    {
        $schema = schema(int_schema($name, metadata: ClickHouseMetadata::sortingKey(0)));
        $table = to_clickhouse_schema_table($schema, 'orders');

        static::assertSame([$key], $table->options->orderBy);
        static::assertEquals($schema, clickhouse_table_to_flow_schema($table));
    }

    public function test_primary_key_that_is_no_prefix_of_the_sorting_key(): void
    {
        $this->expectExceptionObject(
            new InvalidArgumentException(
                'Table "orders" has the primary key (b), which is no prefix of its sorting key (a, b). Start the sorting key with the primary key.',
            ),
        );

        to_clickhouse_schema_table(
            schema(
                int_schema('a', metadata: ClickHouseMetadata::sortingKey(0)),
                int_schema('b', metadata: ClickHouseMetadata::sortingKey(1)->merge(ClickHouseMetadata::primaryKey())),
            ),
            'orders',
        );
    }

    public function test_equal_keys_in_the_metadata_and_in_the_options(): void
    {
        $options = clickhouse_table_options(orderBy: ['`id`', 'day'], primaryKey: ['id']);

        static::assertSame(
            $options->normalize(),
            to_clickhouse_schema_table(
                schema(
                    int_schema(
                        'id',
                        metadata: ClickHouseMetadata::sortingKey()->merge(ClickHouseMetadata::primaryKey()),
                    ),
                    date_schema('day', metadata: ClickHouseMetadata::sortingKey()),
                ),
                'orders',
                options: $options,
            )->options->normalize(),
        );
    }

    /**
     * @param list<string> $orderBy
     */
    #[TestWith([['day']])]
    #[TestWith([['id', 'day']])]
    #[TestWith([['toDate(id)']])]
    public function test_different_keys_in_the_metadata_and_in_the_options(array $orderBy): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessageIsOrContains(
            'Table "orders" has the sorting key (id) in the metadata and ('
            . implode(', ', $orderBy)
            . ') in the options. Give it in one place, or the same in both.',
        );

        to_clickhouse_schema_table(
            schema(int_schema('id', metadata: ClickHouseMetadata::sortingKey()), date_schema('day')),
            'orders',
            options: clickhouse_table_options(orderBy: $orderBy),
        );
    }

    public function test_different_primary_keys_in_the_metadata_and_in_the_options(): void
    {
        $this->expectExceptionObject(
            new InvalidArgumentException(
                'Table "orders" has the primary key (id) in the metadata and (day) in the options. Give it in one place, or the same in both.',
            ),
        );

        to_clickhouse_schema_table(
            schema(int_schema('id', metadata: ClickHouseMetadata::primaryKey()), date_schema('day')),
            'orders',
            options: clickhouse_table_options(primaryKey: ['day']),
        );
    }

    public function test_key_column_is_never_nullable(): void
    {
        $table = to_clickhouse_schema_table(
            schema(
                int_schema('a', true, ClickHouseMetadata::type('UInt64')),
                str_schema('b', true),
                definition_from_type('c', type_numeric_string(), true, ClickHouseMetadata::precision(9)),
                str_schema('d', true),
            ),
            'orders',
            options: clickhouse_table_options(orderBy: ['a', 'b', 'c', 'lower(d)']),
        );

        static::assertSame('UInt64', $table->column('a')->type);
        static::assertSame('String', $table->column('b')->type);
        static::assertSame('Decimal(9, 0)', $table->column('c')->type);
        static::assertSame('Nullable(String)', $table->column('d')->type);
    }

    public function test_options_of_the_caller_stay(): void
    {
        $options = clickhouse_table_options(
            engine: 'ReplacingMergeTree(day)',
            partitionBy: 'toYYYYMM(day)',
            sampleBy: 'id',
            ttl: 'day + toIntervalYear(1)',
            settings: ['index_granularity' => 4096],
            indexes: ['idx id TYPE minmax GRANULARITY 1'],
            checks: ['positive CHECK id > 0'],
            projections: ['by_day (SELECT day, count() GROUP BY day)'],
            comment: 'orders of the shop',
        );

        static::assertSame(
            [...$options->normalize(), 'order_by' => ['id']],
            to_clickhouse_schema_table(
                schema(int_schema('id', metadata: ClickHouseMetadata::sortingKey()), date_schema('day')),
                'orders',
                options: $options,
            )->options->normalize(),
        );
    }

    #[TestWith(['UInt64'])]
    #[TestWith(["Enum8('a' = 1, 'b' = 2)"])]
    #[TestWith(['FixedString(3)'])]
    #[TestWith(['LowCardinality(String)'])]
    #[TestWith(['LowCardinality(Nullable(String))'])]
    #[TestWith(['DateTime64(3)'])]
    #[TestWith(['Array(Decimal(18, 2))'])]
    #[TestWith(['SimpleAggregateFunction(any, Nullable(String))'])]
    public function test_type_that_the_flow_type_does_not_say(string $type): void
    {
        $table = clickhouse_table('orders', [clickhouse_column('c', $type)]);
        $schema = clickhouse_table_to_flow_schema($table);

        static::assertSame(['clickhouse_column_type' => $type], $schema->get('c')->metadata()->normalize());
        static::assertTrue($table->isEqual(to_clickhouse_schema_table($schema, 'orders')));
    }

    public function test_type_that_the_flow_type_says(): void
    {
        static::assertEquals(
            schema(
                int_schema('a'),
                str_schema('b'),
                str_schema('c', true),
                definition_from_type(
                    'd',
                    type_numeric_string(),
                    metadata: ClickHouseMetadata::precision(18)->merge(ClickHouseMetadata::scale(2)),
                ),
                definition_from_type(
                    'e',
                    type_numeric_string(),
                    true,
                    ClickHouseMetadata::precision(9)->merge(ClickHouseMetadata::scale(0)),
                ),
            ),
            clickhouse_table_to_flow_schema(clickhouse_table('orders', [
                clickhouse_column('a', 'Int64'),
                clickhouse_column('b', 'String'),
                clickhouse_column('c', 'Nullable(String)'),
                clickhouse_column('d', 'Decimal(18, 2)'),
                clickhouse_column('e', 'Nullable(Decimal(9, 0))'),
            ])),
        );
    }

    public function test_keys_that_are_plain_columns(): void
    {
        static::assertEquals(
            schema(
                date_schema('day', metadata: ClickHouseMetadata::sortingKey(1)),
                int_schema('id', metadata: ClickHouseMetadata::sortingKey(0)->merge(ClickHouseMetadata::primaryKey(0))),
            ),
            clickhouse_table_to_flow_schema(clickhouse_table(
                'orders',
                [clickhouse_column('day', 'Date32'), clickhouse_column('id', 'Int64')],
                clickhouse_table_options(orderBy: ['id', 'day'], primaryKey: ['id']),
            )),
        );
    }

    public function test_key_with_an_expression(): void
    {
        $table = clickhouse_table(
            'orders',
            [clickhouse_column('day', 'Date32'), clickhouse_column('id', 'Int64')],
            clickhouse_table_options(orderBy: ['id', 'toYYYYMM(day)'], primaryKey: ['id']),
        );
        $schema = clickhouse_table_to_flow_schema($table);

        static::assertEquals(schema(date_schema('day'), int_schema('id')), $schema);
        static::assertTrue($table->isEqual(to_clickhouse_schema_table($schema, 'orders', options: $table->options)));
    }

    /**
     * @param list<string> $orderBy
     */
    #[TestWith([['id']])]
    #[TestWith([['id', 'lower(note)']])]
    public function test_nullable_key_column_of_a_table_keeps_its_type(array $orderBy): void
    {
        $table = clickhouse_table(
            'orders',
            [clickhouse_column('id', 'Nullable(Int64)'), clickhouse_column('note', 'String')],
            clickhouse_table_options(orderBy: $orderBy, settings: ['allow_nullable_key' => 1]),
        );
        $schema = clickhouse_table_to_flow_schema($table);

        static::assertTrue($schema->get('id')->isNullable());
        static::assertTrue($table->isEqual(to_clickhouse_schema_table($schema, 'orders', options: $table->options)));
    }

    public function test_definition_of_a_column_without_a_table(): void
    {
        static::assertEquals(
            int_schema('id', metadata: ClickHouseMetadata::type('UInt32')),
            new SchemaConverter()->toFlowDefinition(clickhouse_column('id', 'UInt32')),
        );
    }

    public function test_type_that_flow_refuses(): void
    {
        $this->expectExceptionMessageIsOrContains('Column "data": ClickHouse type "JSON" has no Flow type.');

        clickhouse_table_to_flow_schema(clickhouse_table('orders', [clickhouse_column('data', 'JSON')]));
    }

    public function test_full_table_to_schema_and_back(): void
    {
        $table = clickhouse_table(
            'orders',
            [
                clickhouse_column('id', 'UInt64'),
                clickhouse_column('day', 'Date', DefaultKind::DEFAULT, 'toDate(created)', 'the day'),
                clickhouse_column('created', "DateTime64(3, 'UTC')", codec: 'Delta(8), ZSTD(1)'),
                clickhouse_column('price', 'Decimal(18, 2)', DefaultKind::DEFAULT, '0'),
                clickhouse_column('raw', 'String', DefaultKind::EPHEMERAL),
                clickhouse_column('raw_upper', 'String', DefaultKind::MATERIALIZED, 'upper(raw)'),
                clickhouse_column('next_id', 'UInt64', DefaultKind::ALIAS, 'id + 1'),
                clickhouse_column('note', 'String', ttl: 'day + toIntervalDay(1)'),
            ],
            clickhouse_table_options(
                engine: 'ReplacingMergeTree(created)',
                orderBy: ['id', 'day'],
                primaryKey: ['id'],
                partitionBy: 'toYYYYMM(day)',
                sampleBy: 'id',
                ttl: 'day + toIntervalYear(1)',
                settings: ['index_granularity' => 4096],
                indexes: ['idx price TYPE minmax GRANULARITY 1'],
                checks: ['positive CHECK price >= 0'],
                projections: ['by_day (SELECT day, count() GROUP BY day)'],
                comment: "it's a table",
            ),
            'shop',
        );

        static::assertTrue($table->isEqual(to_clickhouse_schema_table(
            clickhouse_table_to_flow_schema($table),
            'orders',
            'shop',
            options: $table->options,
        )));
    }
}
