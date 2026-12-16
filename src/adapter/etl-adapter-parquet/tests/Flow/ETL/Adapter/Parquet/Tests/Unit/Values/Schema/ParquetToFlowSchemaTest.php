<?php

declare(strict_types=1);

namespace Flow\ETL\Adapter\Parquet\Tests\Unit\Values\Schema;

use Flow\ETL\Adapter\Parquet\Values\Schema\SchemaConverter;
use Flow\ETL\Tests\FlowTestCase;
use Flow\Parquet\ParquetFile\Schema;
use Flow\Parquet\ParquetFile\Schema\ConvertedType;
use Flow\Parquet\ParquetFile\Schema\FlatColumn;
use Flow\Parquet\ParquetFile\Schema\ListElement;
use Flow\Parquet\ParquetFile\Schema\LogicalType;
use Flow\Parquet\ParquetFile\Schema\MapKey;
use Flow\Parquet\ParquetFile\Schema\MapValue;
use Flow\Parquet\ParquetFile\Schema\NestedColumn;
use Flow\Parquet\ParquetFile\Schema\PhysicalType;
use Flow\Parquet\ParquetFile\Schema\Repetition;

use function Flow\ETL\DSL\bool_schema;
use function Flow\ETL\DSL\date_schema;
use function Flow\ETL\DSL\datetime_schema;
use function Flow\ETL\DSL\float_schema;
use function Flow\ETL\DSL\int_schema;
use function Flow\ETL\DSL\json_schema;
use function Flow\ETL\DSL\list_schema;
use function Flow\ETL\DSL\map_schema;
use function Flow\ETL\DSL\schema;
use function Flow\ETL\DSL\str_schema;
use function Flow\ETL\DSL\structure_schema;
use function Flow\ETL\DSL\time_schema;
use function Flow\ETL\DSL\uuid_schema;
use function Flow\Types\DSL\type_boolean;
use function Flow\Types\DSL\type_equals;
use function Flow\Types\DSL\type_integer;
use function Flow\Types\DSL\type_list;
use function Flow\Types\DSL\type_map;
use function Flow\Types\DSL\type_numeric_string;
use function Flow\Types\DSL\type_optional;
use function Flow\Types\DSL\type_string;
use function Flow\Types\DSL\type_structure;
use function Flow\Types\DSL\type_uuid;

final class ParquetToFlowSchemaTest extends FlowTestCase
{
    public function test_converting_flat_fields_to_flow_schema(): void
    {
        $converted = new SchemaConverter();

        $flowSchema = $converted->toFlowSchema(Schema::with(
            FlatColumn::int32('int32'),
            FlatColumn::int64('int64'),
            FlatColumn::string('string'),
            FlatColumn::float('float'),
            FlatColumn::double('double'),
            FlatColumn::decimal('decimal'),
            FlatColumn::boolean('boolean'),
            FlatColumn::date('date'),
            FlatColumn::time('time'),
            FlatColumn::dateTime('datetime'),
            FlatColumn::uuid('uuid'),
            FlatColumn::json('json'),
            FlatColumn::enum('enum'),
        ));

        static::assertEquals(
            schema(
                int_schema('int32', true),
                int_schema('int64', true),
                str_schema('string', true),
                float_schema('float', true),
                float_schema('double', true),
                float_schema('decimal', true),
                bool_schema('boolean', true),
                date_schema('date', true),
                time_schema('time', true),
                datetime_schema('datetime', true),
                uuid_schema('uuid', true),
                json_schema('json', true),
                str_schema('enum', true),
            ),
            $flowSchema,
        );
    }

    public function test_converting_list_to_flow_schema(): void
    {
        $converted = new SchemaConverter();

        $flowSchema = $converted->toFlowSchema(Schema::with(NestedColumn::list('list', ListElement::string())));

        static::assertEquals(schema(list_schema('list', type_list(type_optional(type_string())), true)), $flowSchema);
    }

    public function test_converting_map_to_flow_schema(): void
    {
        $converted = new SchemaConverter();

        $flowSchema = $converted->toFlowSchema(Schema::with(NestedColumn::map(
            'map',
            MapKey::string(),
            MapValue::int64(),
        )));

        static::assertEquals(
            schema(map_schema('map', type_map(type_string(), type_optional(type_integer())), true)),
            $flowSchema,
        );
    }

    public function test_converting_map_without_value_column_to_a_list_of_its_keys(): void
    {
        static::assertEquals(
            schema(
                list_schema('map', type_list(type_integer()), true),
                structure_schema('struct', type_structure(['map' => type_optional(type_list(type_integer()))]), true),
            ),
            new SchemaConverter()->toFlowSchema(Schema::with(
                new NestedColumn(
                    'map',
                    Repetition::OPTIONAL,
                    [
                        new NestedColumn('key_value', Repetition::REPEATED, [
                            FlatColumn::int32('key', Repetition::REQUIRED),
                        ]),
                    ],
                    ConvertedType::MAP,
                    LogicalType::map(),
                ),
                NestedColumn::struct('struct', [
                    new NestedColumn(
                        'map',
                        Repetition::OPTIONAL,
                        [
                            new NestedColumn('key_value', Repetition::REPEATED, [
                                FlatColumn::int32('key', Repetition::REQUIRED),
                            ]),
                        ],
                        ConvertedType::MAP,
                        LogicalType::map(),
                    ),
                ]),
            )),
        );
    }

    public function test_converting_required_maps_inside_a_struct(): void
    {
        static::assertEquals(
            schema(structure_schema(
                'struct',
                type_structure([
                    'keys' => type_list(type_integer()),
                    'map' => type_map(type_integer(), type_string()),
                ]),
                true,
            )),
            new SchemaConverter()->toFlowSchema(Schema::with(NestedColumn::struct('struct', [
                new NestedColumn(
                    'keys',
                    Repetition::REQUIRED,
                    [
                        new NestedColumn('key_value', Repetition::REPEATED, [
                            FlatColumn::int32('key', Repetition::REQUIRED),
                        ]),
                    ],
                    ConvertedType::MAP,
                    LogicalType::map(),
                ),
                new NestedColumn(
                    'map',
                    Repetition::REQUIRED,
                    [
                        new NestedColumn('key_value', Repetition::REPEATED, [
                            FlatColumn::int32('key', Repetition::REQUIRED),
                            FlatColumn::string('value', Repetition::REQUIRED),
                        ]),
                    ],
                    ConvertedType::MAP,
                    LogicalType::map(),
                ),
            ]))),
        );
    }

    public function test_converting_struct_to_flow_schema(): void
    {
        $converted = new SchemaConverter();

        $flowSchema = $converted->toFlowSchema(Schema::with(NestedColumn::struct('struct', [
            FlatColumn::uuid('uuid'),
            FlatColumn::string('name'),
            FlatColumn::boolean('active'),
            FlatColumn::enum('color'),
        ])));

        static::assertEquals(
            schema(structure_schema(
                'struct',
                type_structure([
                    'uuid' => type_optional(type_uuid()),
                    'name' => type_optional(type_string()),
                    'active' => type_optional(type_boolean()),
                    'color' => type_optional(type_string()),
                ]),
                true,
            )),
            $flowSchema,
        );
    }

    public function test_uint64_columns_are_numeric_strings(): void
    {
        $flowSchema = new SchemaConverter()->toFlowSchema(Schema::with(
            new FlatColumn('converted', PhysicalType::INT64, ConvertedType::UINT_64, repetition: Repetition::REQUIRED),
            new FlatColumn('logical', PhysicalType::INT64, logicalType: LogicalType::integer(64, false)),
            new FlatColumn('uint32', PhysicalType::INT32, ConvertedType::UINT_32),
        ));

        static::assertTrue(type_equals(type_numeric_string(), $flowSchema->get('converted')->type()));
        static::assertFalse($flowSchema->get('converted')->isNullable());
        static::assertTrue(type_equals(type_numeric_string(), $flowSchema->get('logical')->type()));
        static::assertTrue($flowSchema->get('logical')->isNullable());
        static::assertTrue(type_equals(type_integer(), $flowSchema->get('uint32')->type()));
        static::assertTrue(type_equals(
            type_optional(type_numeric_string()),
            new SchemaConverter()->parquetToFlowType(
                new FlatColumn('u', PhysicalType::INT64, logicalType: LogicalType::integer(64, false)),
            ),
        ));
        static::assertTrue(type_equals(
            type_numeric_string(),
            new SchemaConverter()->parquetToFlowType(
                new FlatColumn('u', PhysicalType::INT64, ConvertedType::UINT_64, repetition: Repetition::REQUIRED),
            ),
        ));
    }
}
