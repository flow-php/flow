<?php

declare(strict_types=1);

namespace Flow\ETL\Adapter\PostgreSql\Tests\Unit\Values\Schema;

use Flow\ETL\Adapter\PostgreSql\Foundation\Exception\TypeMappingException;
use Flow\ETL\Adapter\PostgreSql\Tests\Fixtures\Converter\MoneyConverter;
use Flow\ETL\Adapter\PostgreSql\Tests\Fixtures\Converter\Mood;
use Flow\ETL\Adapter\PostgreSql\Tests\Fixtures\Converter\MoodConverter;
use Flow\ETL\Adapter\PostgreSql\Tests\Fixtures\Converter\PointConverter;
use Flow\ETL\Adapter\PostgreSql\Values\Schema\TypesMap;
use Flow\PostgreSql\Client\Types\Converter\HstoreConverter;
use Flow\PostgreSql\Client\Types\ResultCaster;
use Flow\PostgreSql\Client\Types\ValueConverters;
use Flow\PostgreSql\Client\Types\ValueType;
use Flow\PostgreSql\QueryBuilder\Schema\ColumnType;
use Flow\Types\Type;
use Flow\Types\Type\Logical\JsonType;
use Flow\Types\Type\Native\IntegerType;
use Flow\Types\Type\Native\StringType;
use Generator;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;

use function Flow\PostgreSql\DSL\column_type_from_string;
use function Flow\Types\DSL\type_array;
use function Flow\Types\DSL\type_boolean;
use function Flow\Types\DSL\type_date;
use function Flow\Types\DSL\type_datetime;
use function Flow\Types\DSL\type_enum;
use function Flow\Types\DSL\type_float;
use function Flow\Types\DSL\type_integer;
use function Flow\Types\DSL\type_json;
use function Flow\Types\DSL\type_list;
use function Flow\Types\DSL\type_map;
use function Flow\Types\DSL\type_numeric_string;
use function Flow\Types\DSL\type_optional;
use function Flow\Types\DSL\type_string;
use function Flow\Types\DSL\type_structure;
use function Flow\Types\DSL\type_time;
use function Flow\Types\DSL\type_time_zone;
use function Flow\Types\DSL\type_uuid;
use function Flow\Types\DSL\type_xml;

final class TypesMapTest extends TestCase
{
    /**
     * The exact Flow type each pg name maps to.
     *
     * @return Generator<string, array{string, Type<mixed>}>
     */
    public static function provide_mapped_types_with_their_flow_type(): Generator
    {
        yield 'int2' => ['int2', type_integer()];
        yield 'int4' => ['int4', type_integer()];
        yield 'int8' => ['int8', type_integer()];
        yield 'oid' => ['oid', type_integer()];
        yield 'float4' => ['float4', type_float()];
        yield 'float8' => ['float8', type_float()];
        yield 'numeric' => ['numeric', type_numeric_string()];
        yield 'bool' => ['bool', type_boolean()];
        yield 'text' => ['text', type_string()];
        yield 'varchar' => ['varchar', type_string()];
        yield 'bpchar' => ['bpchar', type_string()];
        yield 'bytea' => ['bytea', type_string()];
        yield 'date' => ['date', type_date()];
        yield 'time' => ['time', type_time()];
        yield 'timetz' => ['timetz', type_time()];
        yield 'timestamp' => ['timestamp', type_datetime()];
        yield 'timestamptz' => ['timestamptz', type_datetime()];
        yield 'uuid' => ['uuid', type_uuid()];
        yield 'json' => ['json', type_json()];
        yield 'jsonb' => ['jsonb', type_json()];
        yield 'xml' => ['xml', type_xml()];
        yield 'inet' => ['inet', type_string()];
        yield 'cidr' => ['cidr', type_string()];
        yield 'macaddr' => ['macaddr', type_string()];
        yield 'money' => ['money', type_string()];
        yield 'int4range' => ['int4range', type_string()];
        yield 'int8range' => ['int8range', type_string()];
        yield 'numrange' => ['numrange', type_string()];
        yield 'tsrange' => ['tsrange', type_string()];
        yield 'tstzrange' => ['tstzrange', type_string()];
        yield 'daterange' => ['daterange', type_string()];
        yield 'interval takes the text floor' => ['interval', type_string()];
    }

    /**
     * Every pg name the schema map accepts, with a literal in the wire form pg hands to PHP.
     *
     * @return Generator<string, array{string, string}>
     */
    public static function provide_mapped_types_with_a_wire_value(): Generator
    {
        yield 'int2' => ['int2', '42'];
        yield 'int4' => ['int4', '42'];
        yield 'int8' => ['int8', '42'];
        yield 'oid' => ['oid', '42'];
        yield 'float4' => ['float4', '1.5'];
        yield 'float8' => ['float8', '1.5'];
        yield 'numeric' => ['numeric', '10.50'];
        yield 'bool' => ['bool', 't'];
        yield 'text' => ['text', 'abc'];
        yield 'varchar' => ['varchar', 'abc'];
        yield 'bpchar' => ['bpchar', 'abc'];
        yield 'bytea' => ['bytea', '\x68656c6c6f'];
        yield 'date' => ['date', '2026-01-01'];
        yield 'time' => ['time', '12:34:56'];
        yield 'timetz' => ['timetz', '12:34:56+02'];
        yield 'interval' => ['interval', '1 day 01:30:00'];
        yield 'timestamp' => ['timestamp', '2026-01-01 10:00:00'];
        yield 'timestamptz' => ['timestamptz', '2026-01-01 10:00:00+00:00'];
        yield 'uuid' => ['uuid', '123e4567-e89b-12d3-a456-426614174000'];
        yield 'json' => ['json', '{"a":1}'];
        yield 'jsonb' => ['jsonb', '{"a":1}'];
        yield 'xml' => ['xml', '<a>b</a>'];
        yield 'inet' => ['inet', '192.168.1.1'];
        yield 'cidr' => ['cidr', '10.0.0.0/8'];
        yield 'macaddr' => ['macaddr', '08:00:2b:01:02:03'];
        yield 'money' => ['money', '$12.50'];
        yield 'int4range' => ['int4range', '[1,10)'];
        yield 'daterange' => ['daterange', '[2026-01-01,2026-02-01)'];
        yield 'a pg enum reports its own name' => ['mood', 'happy'];
        yield '_int4' => ['_int4', '{1,2}'];
        yield '_text' => ['_text', '{a,b}'];
        yield '_bool' => ['_bool', '{t,f}'];
        yield '_text with a NULL element' => ['_text', '{NULL,a}'];
        yield '_int4 with a NULL element' => ['_int4', '{1,NULL}'];
    }

    /**
     * @return Generator<string, array{string}>
     */
    public static function provide_unmapped_types(): Generator
    {
        foreach (['record', 'point', 'line', 'lseg', 'box', 'path', 'polygon', 'circle'] as $type) {
            yield $type => [$type];
        }
    }

    /**
     * @param Type<mixed> $expected
     */
    #[DataProvider('provide_mapped_types_with_their_flow_type')]
    public function test_every_mapped_postgresql_type_becomes_its_flow_type(string $pgType, Type $expected): void
    {
        static::assertEquals($expected, new TypesMap()->toFlowTypeWithTextFloor(column_type_from_string($pgType)));
    }

    public function test_an_unrecognised_name_is_refused_on_the_catalog_route(): void
    {
        $this->expectException(TypeMappingException::class);
        $this->expectExceptionMessageIs(
            'PostgreSQL type "mood" has no Flow type. Register a TwoWayValueConverter for the type "mood" with $client->converters()->register(), and pass $client->converters() to pgsql_table_to_flow_schema().',
        );

        new TypesMap()->toFlowType(column_type_from_string('mood'), ValueConverters::create());
    }

    public function test_a_registered_converter_wins_over_the_flow_type_of_a_named_type(): void
    {
        $converters = new ValueConverters([new MoneyConverter(), new PointConverter()]);
        $map = new TypesMap();

        foreach ([
            ['money',  type_float()],
            ['_money', type_list(type_optional(type_float()))],
            ['point',  type_list(type_float())],
        ] as [$typeName, $flowType]) {
            static::assertEquals($flowType, $map->toFlowType(ColumnType::custom($typeName), $converters));
            static::assertEquals($flowType, $map->toFlowTypeWithTextFloor(ColumnType::custom($typeName), $converters));
        }
    }

    public function test_a_registered_converter_gives_the_flow_type_of_its_type(): void
    {
        $converters = new ValueConverters([new HstoreConverter(), new MoodConverter()]);
        $map = new TypesMap();

        foreach ([
            [ColumnType::custom('hstore'), type_map(type_string(), type_optional(type_string()))],
            [ColumnType::custom('mood'), type_enum(Mood::class)],
            [ColumnType::custom('_mood'), type_list(type_optional(type_enum(Mood::class)))],
        ] as [$columnType, $flowType]) {
            static::assertEquals($flowType, $map->toFlowType($columnType, $converters));
            static::assertEquals($flowType, $map->toFlowTypeWithTextFloor($columnType, $converters));
        }

        static::assertEquals(
            type_list(type_optional(type_enum(Mood::class))),
            $map->toFlowType(ColumnType::array(ColumnType::custom('mood')), $converters),
        );
    }

    public function test_a_default_converter_gives_the_flow_type_on_the_catalog_route(): void
    {
        static::assertEquals(type_string(), new TypesMap()->toFlowType(
            ColumnType::custom('citext'),
            ValueConverters::create(),
        ));
    }

    public function test_an_unrecognised_name_takes_the_text_floor_on_the_result_route(): void
    {
        static::assertEquals(type_string(), new TypesMap()->toFlowTypeWithTextFloor(column_type_from_string('hstore')));
    }

    #[DataProvider('provide_mapped_types_with_a_wire_value')]
    public function test_every_mapped_type_has_a_caster_arm(string $pgType, string $wireValue): void
    {
        // Map subset of arms, not pairwise: a mapping is only legitimate while the caster produces
        // a value the derived schema accepts.
        $flowType = new TypesMap()->toFlowTypeWithTextFloor(column_type_from_string($pgType));

        static::assertTrue($flowType->isValid($flowType->cast(new ResultCaster()->cast($wireValue, $pgType))));
    }

    #[DataProvider('provide_unmapped_types')]
    public function test_record_and_the_geometric_types_are_refused(string $pgType): void
    {
        $this->expectException(TypeMappingException::class);

        new TypesMap()->toFlowTypeWithTextFloor(column_type_from_string($pgType));
    }

    public function test_an_array_of_an_unmapped_element_type_is_refused(): void
    {
        $this->expectException(TypeMappingException::class);

        new TypesMap()->toFlowTypeWithTextFloor(column_type_from_string('_point'));
    }

    public function test_an_array_type_becomes_a_list_of_its_element_type(): void
    {
        $map = new TypesMap();

        // A pg array may hold SQL NULLs, which the caster preserves, so the element type has to
        // admit them or the read corrupts them.
        static::assertEquals(
            type_list(type_optional(type_integer())),
            $map->toFlowTypeWithTextFloor(column_type_from_string('_int4')),
        );
        static::assertEquals(
            type_list(type_optional(type_string())),
            $map->toFlowTypeWithTextFloor(column_type_from_string('_text')),
        );
        static::assertEquals(
            type_list(type_optional(type_datetime())),
            $map->toFlowTypeWithTextFloor(column_type_from_string('_timestamptz')),
        );
        static::assertEquals(
            type_list(type_optional(type_numeric_string())),
            $map->toFlowTypeWithTextFloor(column_type_from_string('_numeric')),
        );
    }

    #[DataProvider('provide_catalog_array_types')]
    public function test_an_array_column_becomes_a_list_on_the_catalog_route(string $pgType, Type $expected): void
    {
        static::assertEquals($expected, new TypesMap()->toFlowType(column_type_from_string($pgType)));
    }

    /**
     * @return Generator<string, array{string, Type<mixed>}>
     */
    public static function provide_catalog_array_types(): Generator
    {
        yield 'integer[]' => ['integer[]', type_list(type_optional(type_integer()))];
        yield 'text[]' => ['text[]', type_list(type_optional(type_string()))];
        yield 'timestamptz[]' => ['timestamptz[]', type_list(type_optional(type_datetime()))];
        yield 'numeric[]' => ['numeric[]', type_list(type_optional(type_numeric_string()))];
    }

    public function test_value_type_takes_the_override_and_keeps_the_other_defaults(): void
    {
        $map = new TypesMap([IntegerType::class => ValueType::INT2]);

        static::assertSame(ValueType::INT2, $map->valueType('small_count', type_integer()));
        static::assertSame(ValueType::TEXT, $map->valueType('name', type_string()));
    }

    /**
     * @param Type<mixed> $type
     */
    #[DataProvider('provide_flow_types_with_their_value_type')]
    public function test_every_flow_type_has_its_default_value_type(Type $type, ValueType $expected): void
    {
        static::assertSame($expected, new TypesMap()->valueType('column', $type));
    }

    /**
     * @return Generator<string, array{Type<mixed>, ValueType}>
     */
    public static function provide_flow_types_with_their_value_type(): Generator
    {
        yield 'boolean' => [type_boolean(), ValueType::BOOL];
        yield 'datetime' => [type_datetime(), ValueType::TIMESTAMP];
        yield 'numeric string' => [type_numeric_string(), ValueType::NUMERIC];
        yield 'float' => [type_float(), ValueType::FLOAT8];
        yield 'integer' => [type_integer(), ValueType::INT8];
        yield 'json' => [type_json(), ValueType::JSONB];
        yield 'list' => [type_list(type_integer()), ValueType::JSONB];
        yield 'map' => [type_map(type_string(), type_string()), ValueType::JSONB];
        yield 'string' => [type_string(), ValueType::TEXT];
        yield 'structure' => [type_structure(['name' => type_string()]), ValueType::JSONB];
        yield 'uuid' => [type_uuid(), ValueType::UUID];
        yield 'time zone' => [type_time_zone(), ValueType::TEXT];
    }

    public function test_value_type_refuses_an_unmapped_type(): void
    {
        $this->expectException(TypeMappingException::class);

        new TypesMap()->valueType('payload', type_array());
    }

    public function test_to_column_type_maps_numeric_string_to_numeric(): void
    {
        static::assertTrue(
            new TypesMap()
                ->toColumnType(type_numeric_string())
                ->isEqual(ColumnType::numeric()),
        );
    }

    public function test_to_column_type_allows_override(): void
    {
        $map = new TypesMap([], [
            StringType::class => ColumnType::varchar(255),
        ]);

        static::assertTrue($map->toColumnType(type_string())->isEqual(ColumnType::varchar(255)));
    }

    public function test_to_column_type_maps_integer_to_bigint(): void
    {
        $map = new TypesMap();

        static::assertTrue($map->toColumnType(type_integer())->isEqual(ColumnType::bigint()));
    }

    public function test_to_column_type_maps_json_to_jsonb(): void
    {
        $map = new TypesMap();

        static::assertTrue($map->toColumnType(type_json())->isEqual(ColumnType::jsonb()));
    }

    public function test_to_column_type_maps_xml_to_xml(): void
    {
        $map = new TypesMap();

        static::assertTrue($map->toColumnType(type_xml())->isEqual(ColumnType::xml()));
    }

    public function test_to_flow_type_maps_bigint_to_integer(): void
    {
        $map = new TypesMap();

        static::assertInstanceOf(IntegerType::class, $map->toFlowType(ColumnType::bigint()));
    }

    public function test_to_flow_type_maps_jsonb_to_json(): void
    {
        $map = new TypesMap();

        static::assertInstanceOf(JsonType::class, $map->toFlowType(ColumnType::jsonb()));
    }

    public function test_to_flow_type_maps_varchar_to_string(): void
    {
        $map = new TypesMap();

        static::assertInstanceOf(StringType::class, $map->toFlowType(ColumnType::varchar(100)));
    }

    public function test_to_flow_type_floors_an_unknown_type_name_to_string(): void
    {
        static::assertEquals(type_string(), new TypesMap()->toFlowTypeWithTextFloor(ColumnType::custom('hstore')));
    }
}
