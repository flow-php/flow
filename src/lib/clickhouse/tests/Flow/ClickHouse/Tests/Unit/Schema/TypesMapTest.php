<?php

declare(strict_types=1);

namespace Flow\ClickHouse\Tests\Unit\Schema;

use Flow\ClickHouse\Exception\TypeMappingException;
use Flow\ClickHouse\Schema\TypesMap;
use Flow\ClickHouse\Tests\Fixtures\Priority;
use Flow\Types\Exception\InvalidArgumentException as FlowInvalidArgumentException;
use Flow\Types\Type;
use Flow\Types\Type\Logical\DateTimeType;
use Flow\Types\Type\Logical\DateType;
use Flow\Types\Type\Logical\HTMLElementType;
use Flow\Types\Type\Logical\HTMLType;
use Flow\Types\Type\Logical\JsonType;
use Flow\Types\Type\Logical\ListType;
use Flow\Types\Type\Logical\NumericStringType;
use Flow\Types\Type\Logical\TimeType;
use Flow\Types\Type\Logical\TimeZoneType;
use Flow\Types\Type\Logical\UuidType;
use Flow\Types\Type\Logical\XMLElementType;
use Flow\Types\Type\Logical\XMLType;
use Flow\Types\Type\Native\BooleanType;
use Flow\Types\Type\Native\EnumType;
use Flow\Types\Type\Native\FloatType;
use Flow\Types\Type\Native\IntegerType;
use Flow\Types\Type\Native\StringType;
use Generator;
use InvalidArgumentException;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\Attributes\TestWith;
use PHPUnit\Framework\TestCase;

use function Flow\Types\DSL\structure_element;
use function Flow\Types\DSL\type_array;
use function Flow\Types\DSL\type_boolean;
use function Flow\Types\DSL\type_date;
use function Flow\Types\DSL\type_datetime;
use function Flow\Types\DSL\type_enum;
use function Flow\Types\DSL\type_equals;
use function Flow\Types\DSL\type_float;
use function Flow\Types\DSL\type_html;
use function Flow\Types\DSL\type_html_element;
use function Flow\Types\DSL\type_integer;
use function Flow\Types\DSL\type_json;
use function Flow\Types\DSL\type_list;
use function Flow\Types\DSL\type_map;
use function Flow\Types\DSL\type_mixed;
use function Flow\Types\DSL\type_non_empty_string;
use function Flow\Types\DSL\type_null;
use function Flow\Types\DSL\type_numeric_string;
use function Flow\Types\DSL\type_optional;
use function Flow\Types\DSL\type_positive_integer;
use function Flow\Types\DSL\type_string;
use function Flow\Types\DSL\type_structure;
use function Flow\Types\DSL\type_time;
use function Flow\Types\DSL\type_time_zone;
use function Flow\Types\DSL\type_union;
use function Flow\Types\DSL\type_uuid;
use function Flow\Types\DSL\type_xml;
use function Flow\Types\DSL\type_xml_element;

final class TypesMapTest extends TestCase
{
    /**
     * @return Generator<string, array{string, Type<mixed>}>
     */
    public static function accepted_types(): Generator
    {
        foreach (['Int8', 'Int16', 'Int32', 'Int64', 'UInt8', 'UInt16', 'UInt32'] as $type) {
            yield $type => [$type, type_integer()];
        }

        foreach (['UInt64', 'Int128', 'Int256', 'UInt128', 'UInt256', 'Decimal(18, 2)', 'Decimal(76, 38)'] as $type) {
            yield $type => [$type, type_numeric_string()];
        }

        foreach (['Float32', 'Float64'] as $type) {
            yield $type => [$type, type_float()];
        }

        yield 'Bool' => ['Bool', type_boolean()];

        foreach (['String', 'FixedString(16)', "Enum8('a' = 1)", "Enum16('a' = 1000)", 'IPv4', 'IPv6'] as $type) {
            yield $type => [$type, type_string()];
        }

        yield 'UUID' => ['UUID', type_uuid()];
        yield 'Date' => ['Date', type_date()];
        yield 'Date32' => ['Date32', type_date()];
        yield 'DateTime' => ['DateTime', type_datetime()];
        yield 'DateTime with a zone' => ["DateTime('Asia/Tokyo')", type_datetime('Asia/Tokyo')];
        yield 'DateTime64(0)' => ['DateTime64(0)', type_datetime()];
        yield 'DateTime64(6)' => ['DateTime64(6)', type_datetime()];
        yield 'DateTime64 with a zone' => ["DateTime64(3, 'Europe/Warsaw')", type_datetime('Europe/Warsaw')];
        yield 'Time' => ['Time', type_time()];
        yield 'Time64(0)' => ['Time64(0)', type_time()];
        yield 'Time64(6)' => ['Time64(6)', type_time()];
        yield 'Nothing' => ['Nothing', type_null()];
        yield 'NULL' => ['Nullable(Nothing)', type_optional(type_null())];
        yield 'empty array' => ['Array(Nothing)', type_list(type_null())];
        yield 'Nullable' => ['Nullable(String)', type_optional(type_string())];
        yield 'LowCardinality' => ['LowCardinality(String)', type_string()];
        yield 'LowCardinality of Nullable' => ['LowCardinality(Nullable(String))', type_optional(type_string())];
        yield 'Array' => ['Array(UInt8)', type_list(type_integer())];
        yield 'Array of Nullable' => [
            'Array(Nullable(Decimal(18, 4)))',
            type_list(type_optional(type_numeric_string())),
        ];
        yield 'Map with a String key' => ['Map(String, UInt64)', type_map(type_string(), type_numeric_string())];
        yield 'Map with an integer key' => ['Map(Int64, Bool)', type_map(type_integer(), type_boolean())];

        foreach (['FixedString(2)', "Enum8('a' = 1)", "Enum16('a' = 1)", 'IPv4', 'IPv6'] as $type) {
            yield 'Map with a key of ' . $type => ["Map({$type}, Bool)", type_map(type_string(), type_boolean())];
        }

        yield 'Map with a LowCardinality key' => [
            'Map(LowCardinality(String), Array(UInt64))',
            type_map(type_string(), type_list(type_numeric_string())),
        ];
        yield 'Tuple' => [
            'Tuple(a UInt8, b Nullable(String))',
            type_structure(['a' => type_integer(), 'b' => type_optional(type_string())]),
        ];
        yield 'Array of Tuple' => [
            'Array(Tuple(a UInt8, b Array(String)))',
            type_list(type_structure(['a' => type_integer(), 'b' => type_list(type_string())])),
        ];
        yield 'Nested' => [
            'Nested(a UInt8, b Array(String))',
            type_list(type_structure(['a' => type_integer(), 'b' => type_list(type_string())])),
        ];
        yield 'SimpleAggregateFunction' => ['SimpleAggregateFunction(sum, UInt64)', type_numeric_string()];
        yield 'SimpleAggregateFunction with a parameter' => [
            'SimpleAggregateFunction(groupArrayArray(5), Array(UInt8))',
            type_list(type_integer()),
        ];
        yield 'Enum with quoted brackets, commas and quotes' => [
            "Enum8('a' = 1, 'b, c)' = 2, 'it\\'s' = 3)",
            type_string(),
        ];
        yield 'Array of Enum' => ["Array(Enum8('a' = 1, 'b, c)' = 2, 'it\\'s' = 3))", type_list(type_string())];
        yield 'Enum before another Tuple field' => [
            "Tuple(kind Enum8('a' = 1, 'b, c)' = 2, 'it\\'s' = 3), size UInt8)",
            type_structure(['kind' => type_string(), 'size' => type_integer()]),
        ];
        yield 'Tuple field name in backticks' => [
            'Tuple(`a b, (c\\`d` UInt8, e String)',
            type_structure(['a b, (c`d' => type_integer(), 'e' => type_string()]),
        ];
        yield 'Tuple field name with a backslash and a line break' => [
            'Tuple(`a\\\\b\\nc` UInt8)',
            type_structure(["a\\b\nc" => type_integer()]),
        ];
        yield 'Tuple field named as a type' => [
            'Tuple(String UInt8)',
            type_structure(['String' => type_integer()]),
        ];
    }

    /**
     * @return Generator<string, array{string, string}>
     */
    public static function refused_types(): Generator
    {
        foreach ([
            'JSON' => 'JSON',
            'JSON(max_dynamic_paths=8)' => 'JSON(max_dynamic_paths=8)',
            'Variant(String, UInt8)' => 'Variant(String, UInt8)',
            'Dynamic' => 'Dynamic',
            'AggregateFunction(sum, UInt64)' => 'AggregateFunction(sum, UInt64)',
            'Point' => 'Point',
            'BFloat16' => 'BFloat16',
            'Tuple()' => 'Tuple()',
            'Nested()' => 'Nested()',
            'SimpleAggregateFunction(any, JSON)' => 'JSON',
            'Array(JSON)' => 'JSON',
            'Map(String, JSON)' => 'JSON',
            'Tuple(a JSON)' => 'JSON',
            'Array(Variant(String, UInt8))' => 'Variant(String, UInt8)',
        ] as $type => $refused) {
            yield 'no type: ' . $type => [$type, TypeMappingException::noFlowType($refused)->getMessage()];
        }

        foreach ([
            '' => '',
            'Array(String' => 'Array(String',
            'Nullable(UInt88' => 'Nullable(UInt88',
            'Map(String, String))' => 'Map(String, String))',
            "Tuple(a Enum8('a = 1))" => "Tuple(a Enum8('a = 1))",
            "Nested(a String, b Enum8('a = 1))" => "Nested(a String, b Enum8('a = 1))",
            "DateTime64(3, 'UTC)" => "DateTime64(3, 'UTC)",
            'SimpleAggregateFunction(sum, Map(String, (UInt8)' => 'SimpleAggregateFunction(sum, Map(String, (UInt8)',
            "Array(Map(String, 'x))" => "Map(String, 'x)",
            'Map(String)' => 'Map(String)',
            'Map(String, )' => 'Map(String, )',
            'Map()' => 'Map()',
            'SimpleAggregateFunction(sum)' => 'SimpleAggregateFunction(sum)',
            'Array(Map(String))' => 'Map(String)',
            'Array()' => 'Array()',
            'Nullable' => 'Nullable',
            'LowCardinality()' => 'LowCardinality()',
        ] as $type => $refused) {
            yield 'broken: ' . $type => [$type, TypeMappingException::brokenType($refused)->getMessage()];
        }

        foreach ([
            'DateTime64(7)' => 'DateTime64(7)',
            "DateTime64(9, 'UTC')" => "DateTime64(9, 'UTC')",
            'Time64(7)' => 'Time64(7)',
            'Array(DateTime64(9))' => 'DateTime64(9)',
            'Map(String, DateTime64(9))' => 'DateTime64(9)',
            'Tuple(a DateTime64(9))' => 'DateTime64(9)',
        ] as $type => $refused) {
            yield 'fraction: ' . $type => [$type, TypeMappingException::fractionTooLong($refused)->getMessage()];
        }

        foreach ([
            'Tuple(UInt8, String)' => ['Tuple(UInt8, String)', 'UInt8'],
            'Tuple(Decimal(18, 2))' => ['Tuple(Decimal(18, 2))', 'Decimal(18, 2)'],
            'Array(Tuple(UInt8))' => ['Tuple(UInt8)', 'UInt8'],
            'Nested(UInt8)' => ['Nested(UInt8)', 'UInt8'],
            'Map(String, Tuple(UInt8))' => ['Tuple(UInt8)', 'UInt8'],
            'Tuple(a Tuple(UInt8))' => ['Tuple(UInt8)', 'UInt8'],
        ] as $type => [$refused, $element]) {
            yield 'tuple: ' . $type => [
                $type,
                TypeMappingException::unnamedTupleElement($refused, $element)->getMessage(),
            ];
        }

        foreach ([
            'Map(UUID, String)' => 'uuid',
            'Map(UInt64, String)' => 'numeric-string',
            'Map(Date, String)' => 'date',
            'Array(Map(UUID, String))' => 'uuid',
            'Map(String, Map(UUID, String))' => 'uuid',
            'Tuple(a Map(UUID, String))' => 'uuid',
        ] as $type => $key) {
            yield 'map key: ' . $type => [$type, TypeMappingException::mapKey($key)->getMessage()];
        }
    }

    /**
     * @return Generator<string, array{Type<mixed>, string}>
     */
    public static function flow_types_with_a_way_back(): Generator
    {
        yield 'integer' => [type_integer(), 'Int64'];
        yield 'float' => [type_float(), 'Float64'];
        yield 'boolean' => [type_boolean(), 'Bool'];
        yield 'string' => [type_string(), 'String'];
        yield 'uuid' => [type_uuid(), 'UUID'];
        yield 'date' => [type_date(), 'Date32'];
        yield 'datetime' => [type_datetime(), "DateTime64(6, 'UTC')"];
        yield 'datetime with a zone' => [type_datetime('Europe/Warsaw'), "DateTime64(6, 'Europe/Warsaw')"];
        yield 'time' => [type_time(), 'Time64(6)'];
        yield 'list' => [type_list(type_integer()), 'Array(Int64)'];
        yield 'list of nullable' => [type_list(type_optional(type_string())), 'Array(Nullable(String))'];
        yield 'map' => [type_map(type_string(), type_boolean()), 'Map(String, Bool)'];
        yield 'map of lists' => [
            type_map(type_string(), type_list(type_integer())),
            'Map(String, Array(Int64))',
        ];
        yield 'map with an integer key' => [type_map(type_integer(), type_uuid()), 'Map(Int64, UUID)'];
        yield 'structure' => [
            type_structure(['a' => type_integer(), 'b_2' => type_optional(type_date())]),
            'Tuple(a Int64, b_2 Nullable(Date32))',
        ];
        yield 'structure with names that need quotes' => [
            type_structure(['a b, (c`d' => type_integer(), "a\\b\nc" => type_string(), '1a' => type_float()]),
            'Tuple(`a b, (c\\`d` Int64, `a\\\\b\\nc` String, `1a` Float64)',
        ];
        yield 'structure with keywords as names' => [
            type_structure(['null' => type_integer(), 'Select' => type_string()]),
            'Tuple(`null` Int64, `Select` String)',
        ];
        yield 'structure with a number as a name' => [type_structure([7 => type_integer()]), 'Tuple(`7` Int64)'];
        yield 'structure in a list' => [
            type_list(type_structure(['a' => type_list(type_string())])),
            'Array(Tuple(a Array(String)))',
        ];
    }

    /**
     * @return Generator<string, array{Type<mixed>, string}>
     */
    public static function flow_types_stored_as_text(): Generator
    {
        yield 'enum' => [type_enum(Priority::class), 'String'];
        yield 'time zone' => [type_time_zone(), 'String'];
        yield 'xml' => [type_xml(), 'String'];
        yield 'xml element' => [type_xml_element(), 'String'];
        yield 'html' => [type_html(), 'String'];
        yield 'html element' => [type_html_element(), 'String'];
        yield 'json' => [type_json(), 'String'];
    }

    /**
     * @return Generator<string, array{Type<mixed>, string}>
     */
    public static function refused_flow_types(): Generator
    {
        foreach ([
            type_numeric_string(),
            type_optional(type_numeric_string()),
            type_list(type_numeric_string()),
        ] as $type) {
            yield 'precision: ' . $type->toString() => [
                $type,
                TypeMappingException::noPrecision('numeric-string')->getMessage(),
            ];
        }

        foreach ([
            [type_optional(type_list(type_string())), '?list<string>', 'Array(String)'],
            [type_optional(type_map(type_string(), type_string())), '?map<string, string>', 'Map(String, String)'],
            [type_optional(type_structure(['a' => type_string()])), '?structure{a: string}', 'Tuple(a String)'],
            [type_list(type_optional(type_list(type_string()))), '?list<string>', 'Array(String)'],
        ] as [$type, $refused, $clickHouseType]) {
            yield 'nullable: ' . $type->toString() => [
                $type,
                'Flow type "'
                    . $refused
                    . '" is nullable. ClickHouse has no nullable form of the type "'
                    . $clickHouseType
                    . '". Make the column not nullable, or use another ClickHouse type.',
            ];
        }

        foreach (['+02:00', '-05:30'] as $zone) {
            yield 'offset zone: ' . $zone => [
                type_list(type_datetime($zone)),
                'A datetime of Flow has the offset "'
                    . $zone
                    . '" as its time zone, and ClickHouse knows only named zones. Use a named zone, for example "Europe/Warsaw" or "UTC".',
            ];
        }

        yield 'optional field' => [
            type_structure([
                'id' => type_integer(),
                'note' => structure_element('note', type_string(), true),
            ]),
            'Flow type "structure{id: integer, note?: string}" has the optional field "note", and a ClickHouse Tuple has all fields. Make the field a nullable one.',
        ];

        yield 'map key' => [
            type_map(type_non_empty_string(), type_string()),
            TypeMappingException::mapKey('non_empty_string')->getMessage(),
        ];

        foreach ([
            [type_mixed(), 'mixed'],
            [type_null(), 'null'],
            [type_array(), 'array<mixed>'],
            [type_union(type_string(), type_integer()), 'integer|string'],
            [type_positive_integer(), 'positive_integer'],
            [type_non_empty_string(), 'non_empty_string'],
            [type_optional(type_array()), 'array<mixed>'],
            [type_list(type_mixed()), 'mixed'],
            [type_map(type_string(), type_mixed()), 'mixed'],
            [type_structure(['a' => type_mixed()]), 'mixed'],
        ] as [$type, $refused]) {
            yield 'no type: ' . $type->toString() => [
                $type,
                TypeMappingException::noClickHouseType($refused)->getMessage(),
            ];
        }
    }

    /**
     * @param Type<mixed> $type
     */
    #[DataProvider('flow_types_stored_as_text')]
    public function test_to_clickhouse_type_of_a_type_stored_as_text(Type $type, string $clickHouseType): void
    {
        static::assertSame($clickHouseType, new TypesMap()->toClickHouseType($type));
    }

    #[TestWith([new IntegerType(), 'Nullable(Int64)'])]
    #[TestWith([new FloatType(), 'Nullable(Float64)'])]
    #[TestWith([new BooleanType(), 'Nullable(Bool)'])]
    #[TestWith([new StringType(), 'Nullable(String)'])]
    #[TestWith([new EnumType(Priority::class), 'Nullable(String)'])]
    #[TestWith([new TimeZoneType(), 'Nullable(String)'])]
    #[TestWith([new XMLType(), 'Nullable(String)'])]
    #[TestWith([new XMLElementType(), 'Nullable(String)'])]
    #[TestWith([new HTMLType(), 'Nullable(String)'])]
    #[TestWith([new HTMLElementType(), 'Nullable(String)'])]
    #[TestWith([new JsonType(), 'Nullable(String)'])]
    #[TestWith([new UuidType(), 'Nullable(UUID)'])]
    #[TestWith([new DateType(), 'Nullable(Date32)'])]
    #[TestWith([new DateTimeType('Asia/Tokyo'), "Nullable(DateTime64(6, 'Asia/Tokyo'))"])]
    #[TestWith([new TimeType(), 'Nullable(Time64(6))'])]
    public function test_to_clickhouse_type_of_a_nullable_type(Type $type, string $clickHouseType): void
    {
        static::assertSame($clickHouseType, new TypesMap()->toClickHouseType(type_optional($type)));
    }

    /**
     * @param Type<mixed> $type
     */
    #[DataProvider('flow_types_with_a_way_back')]
    public function test_to_clickhouse_type_and_back(Type $type, string $clickHouseType): void
    {
        $map = new TypesMap();
        $back = $map->toFlowType($clickHouseType);

        static::assertSame($clickHouseType, $map->toClickHouseType($type));
        static::assertTrue(type_equals($type, $back), $back->toString());
    }

    /**
     * @param Type<mixed> $type
     */
    #[DataProvider('refused_flow_types')]
    public function test_to_clickhouse_type_refuses(Type $type, string $message): void
    {
        try {
            new TypesMap()->toClickHouseType($type);
        } catch (TypeMappingException $e) {
            static::assertSame($message, $e->getMessage());

            return;
        }

        static::fail('The type was not refused.');
    }

    public function test_to_clickhouse_type_with_an_override(): void
    {
        $map = new TypesMap(clickHouseTypes: [DateType::class => 'Date', NumericStringType::class => 'Decimal(18, 2)']);

        static::assertSame('Date', $map->toClickHouseType(type_date()));
        static::assertSame('Array(Date)', $map->toClickHouseType(type_list(type_date())));
        static::assertSame('Nullable(Date)', $map->toClickHouseType(type_optional(type_date())));
        static::assertSame('Nullable(Decimal(18, 2))', $map->toClickHouseType(type_optional(type_numeric_string())));
        static::assertSame('Int64', $map->toClickHouseType(type_integer()));
    }

    public function test_to_clickhouse_type_with_an_override_that_can_be_null(): void
    {
        static::assertSame(
            'Nullable(String)',
            new TypesMap(clickHouseTypes: [ListType::class => 'String'])->toClickHouseType(type_optional(
                type_list(type_mixed()),
            )),
        );
    }

    #[TestWith(['LowCardinality(String)', 'LowCardinality(Nullable(String))'])]
    #[TestWith(['LowCardinality(FixedString(3))', 'LowCardinality(Nullable(FixedString(3)))'])]
    #[TestWith(['LowCardinality(Nullable(String))', 'LowCardinality(Nullable(String))'])]
    #[TestWith(['Nullable(String)', 'Nullable(String)'])]
    #[TestWith(['SimpleAggregateFunction(sum, Int64)', 'SimpleAggregateFunction(sum, Nullable(Int64))'])]
    #[TestWith(['SimpleAggregateFunction(any,Nullable(String))', 'SimpleAggregateFunction(any,Nullable(String))'])]
    #[TestWith(['Variant(String, UInt8)', 'Variant(String, UInt8)'])]
    #[TestWith(['Dynamic', 'Dynamic'])]
    public function test_to_clickhouse_type_puts_nullable_where_the_server_accepts_it(
        string $override,
        string $clickHouseType,
    ): void {
        static::assertSame(
            $clickHouseType,
            new TypesMap(clickHouseTypes: [StringType::class => $override])->toClickHouseType(
                type_optional(type_string()),
            ),
        );
    }

    #[TestWith(['Map(String, String)'])]
    #[TestWith(['AggregateFunction(sum, UInt64)'])]
    #[TestWith(['Nested(a String)'])]
    #[TestWith(['Point'])]
    #[TestWith(['Ring'])]
    public function test_to_clickhouse_type_with_an_override_that_cannot_be_null(string $override): void
    {
        $this->expectException(TypeMappingException::class);
        $this->expectExceptionMessageIs(
            'Flow type "?json" is nullable. ClickHouse has no nullable form of the type "'
            . $override
            . '". Make the column not nullable, or use another ClickHouse type.',
        );

        new TypesMap(clickHouseTypes: [JsonType::class => $override])->toClickHouseType(type_optional(type_json()));
    }

    /**
     * @param Type<mixed> $expected
     */
    #[DataProvider('accepted_types')]
    public function test_to_flow_type(string $clickHouseType, Type $expected): void
    {
        $type = new TypesMap()->toFlowType($clickHouseType);

        static::assertTrue(type_equals($expected, $type), $type->toString());
    }

    #[DataProvider('refused_types')]
    public function test_to_flow_type_refuses(string $clickHouseType, string $message): void
    {
        try {
            new TypesMap()->toFlowType($clickHouseType);
        } catch (TypeMappingException $e) {
            static::assertSame($message, $e->getMessage());

            return;
        }

        static::fail('The type was not refused.');
    }

    #[TestWith([
        "DateTime('Fixed/UTC+03:00:00')",
        'ClickHouse type "DateTime(\'Fixed/UTC+03:00:00\')" has the time zone "Fixed/UTC+03:00:00", which Flow does not know.',
    ])]
    #[TestWith([
        "Array(DateTime64(3, 'EST'))",
        'ClickHouse type "DateTime64(3, \'EST\')" has the time zone "EST", which Flow does not know.',
    ])]
    public function test_to_flow_type_refuses_an_unknown_zone(string $clickHouseType, string $message): void
    {
        try {
            new TypesMap()->toFlowType($clickHouseType);
        } catch (TypeMappingException $e) {
            static::assertSame($message, $e->getMessage());
            static::assertInstanceOf(FlowInvalidArgumentException::class, $e->getPrevious());

            return;
        }

        static::fail('The type was not refused.');
    }

    public function test_to_flow_type_keeps_the_error_of_a_broken_type(): void
    {
        try {
            new TypesMap()->toFlowType('Map(String, String))');
        } catch (TypeMappingException $e) {
            static::assertInstanceOf(InvalidArgumentException::class, $e->getPrevious());

            return;
        }

        static::fail('The type was not refused.');
    }

    public function test_to_flow_type_with_an_override(): void
    {
        $map = new TypesMap(['JSON' => type_json()]);

        static::assertTrue(type_equals(type_json(), $map->toFlowType('JSON')));
        static::assertTrue(type_equals(type_list(type_json()), $map->toFlowType('Array(JSON)')));
        static::assertTrue(type_equals(type_structure([
            'a' => type_integer(),
            'b' => type_json(),
        ]), $map->toFlowType('Tuple(a UInt8, b JSON)')));
        static::assertTrue(type_equals(
            type_map(type_string(), type_optional(type_json())),
            $map->toFlowType('Map(String, Nullable(JSON))'),
        ));
    }

    public function test_to_flow_type_with_an_override_for_a_full_text(): void
    {
        $map = new TypesMap(['Decimal(18, 2)' => type_float()]);

        static::assertTrue(type_equals(type_float(), $map->toFlowType('Decimal(18, 2)')));
        static::assertTrue(type_equals(type_list(type_float()), $map->toFlowType('Array(Decimal(18, 2))')));
        static::assertTrue(type_equals(type_numeric_string(), $map->toFlowType('Decimal(18, 4)')));
    }

    public function test_to_flow_type_with_an_override_for_a_name(): void
    {
        $map = new TypesMap(['JSON' => type_json()]);

        static::assertTrue(type_equals(type_json(), $map->toFlowType('JSON(max_dynamic_paths=8)')));
        static::assertTrue(type_equals(type_list(type_json()), $map->toFlowType('Array(JSON(max_dynamic_paths=8))')));
    }

    public function test_to_flow_type_prefers_an_override_for_a_full_text(): void
    {
        $map = new TypesMap(['Decimal' => type_string(), 'Decimal(18, 2)' => type_float()]);

        static::assertTrue(type_equals(type_float(), $map->toFlowType('Decimal(18, 2)')));
        static::assertTrue(type_equals(type_string(), $map->toFlowType('Decimal(18, 4)')));
    }

    #[TestWith(['DateTime64(9)'])]
    #[TestWith(['Tuple(UInt8, String)'])]
    #[TestWith(['Map(UUID, String)'])]
    public function test_to_flow_type_with_an_override_for_a_refused_type(string $clickHouseType): void
    {
        static::assertTrue(type_equals(
            type_string(),
            new TypesMap([$clickHouseType => type_string()])->toFlowType($clickHouseType),
        ));
    }
}
