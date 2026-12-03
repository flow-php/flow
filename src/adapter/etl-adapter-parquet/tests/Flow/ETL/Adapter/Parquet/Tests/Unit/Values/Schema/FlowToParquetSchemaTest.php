<?php

declare(strict_types=1);

namespace Flow\ETL\Adapter\Parquet\Tests\Unit\Values\Schema;

use Flow\ETL\Adapter\Parquet\Values\Schema\SchemaConverter;
use Flow\ETL\Foundation\Exception\RuntimeException;
use Flow\ETL\Tests\FlowTestCase;
use Flow\Parquet\ParquetFile\Schema as ParquetSchema;
use Flow\Parquet\ParquetFile\Schema\FlatColumn;
use Flow\Parquet\ParquetFile\Schema\NestedColumn;

use function Flow\ETL\DSL\bool_schema;
use function Flow\ETL\DSL\datetime_schema;
use function Flow\ETL\DSL\definition_from_type;
use function Flow\ETL\DSL\float_schema;
use function Flow\ETL\DSL\integer_schema;
use function Flow\ETL\DSL\json_schema;
use function Flow\ETL\DSL\list_schema;
use function Flow\ETL\DSL\map_schema;
use function Flow\ETL\DSL\schema;
use function Flow\ETL\DSL\string_schema;
use function Flow\ETL\DSL\structure_schema;
use function Flow\Types\DSL\structure_element;
use function Flow\Types\DSL\type_boolean;
use function Flow\Types\DSL\type_integer;
use function Flow\Types\DSL\type_list;
use function Flow\Types\DSL\type_map;
use function Flow\Types\DSL\type_numeric_string;
use function Flow\Types\DSL\type_string;
use function Flow\Types\DSL\type_structure;

final class FlowToParquetSchemaTest extends FlowTestCase
{
    public function test_convert_etl_entries_to_parquet_fields(): void
    {
        static::assertEquals(
            ParquetSchema::with(
                FlatColumn::int64('integer', ParquetSchema\Repetition::REQUIRED),
                FlatColumn::boolean('boolean', ParquetSchema\Repetition::REQUIRED),
                FlatColumn::string('string', ParquetSchema\Repetition::REQUIRED),
                FlatColumn::double('float', ParquetSchema\Repetition::REQUIRED),
                FlatColumn::dateTime('datetime', ParquetSchema\Repetition::REQUIRED),
                FlatColumn::json('json', ParquetSchema\Repetition::REQUIRED),
                NestedColumn::list('list', ParquetSchema\ListElement::string(true), ParquetSchema\Repetition::REQUIRED),
                NestedColumn::list(
                    'list_of_structs',
                    ParquetSchema\ListElement::structure([
                        FlatColumn::int64('integer', ParquetSchema\Repetition::REQUIRED),
                        FlatColumn::boolean('boolean', ParquetSchema\Repetition::REQUIRED),
                    ], true),
                    ParquetSchema\Repetition::REQUIRED,
                ),
                NestedColumn::struct(
                    'structure',
                    [FlatColumn::string('a', ParquetSchema\Repetition::REQUIRED)],
                    ParquetSchema\Repetition::REQUIRED,
                ),
                NestedColumn::map(
                    'map',
                    ParquetSchema\MapKey::string(),
                    ParquetSchema\MapValue::int64(true),
                    ParquetSchema\Repetition::REQUIRED,
                ),
            ),
            new SchemaConverter()->toParquetSchema(schema(
                integer_schema('integer'),
                bool_schema('boolean'),
                string_schema('string'),
                float_schema('float'),
                datetime_schema('datetime'),
                json_schema('json'),
                list_schema('list', type_list(type_string())),
                list_schema(
                    'list_of_structs',
                    type_list(type_structure([
                        'integer' => type_integer(),
                        'boolean' => type_boolean(),
                    ])),
                ),
                structure_schema('structure', type_structure([
                    'a' => type_string(),
                ])),
                map_schema('map', type_map(type_string(), type_integer())),
            )),
        );
    }

    public function test_converting_structure_with_optional_elements_throws(): void
    {
        $this->expectException(RuntimeException::class);
        $this->expectExceptionMessageIsOrContains(
            'Parquet schema does not support structure optional elements, given: structure{a: string, b?: string}',
        );

        new SchemaConverter()->toParquetSchema(schema(structure_schema('structure', type_structure([
            'a' => type_string(),
            'b' => structure_element('b', type_string(), optional: true),
        ]))));
    }

    public function test_converting_structure_with_an_interleaved_optional_element_throws(): void
    {
        $this->expectException(RuntimeException::class);
        $this->expectExceptionMessageIsOrContains(
            'Parquet schema does not support structure optional elements, given: structure{b?: string, a: string}',
        );

        new SchemaConverter()->toParquetSchema(schema(structure_schema('structure', type_structure([
            'b' => structure_element('b', type_string(), optional: true),
            'a' => type_string(),
        ]))));
    }

    public function test_converting_nested_structure_with_optional_elements_throws(): void
    {
        $this->expectException(RuntimeException::class);
        $this->expectExceptionMessageIsOrContains(
            'Parquet schema does not support structure optional elements, given: structure{b: string, c?: string}',
        );

        new SchemaConverter()->toParquetSchema(schema(structure_schema('structure', type_structure([
            'a' => type_structure(['b' => type_string(), 'c' => structure_element('c', type_string(), optional: true)]),
        ]))));
    }

    public function test_a_numeric_string_column_is_written_as_a_string(): void
    {
        static::assertEquals(
            ParquetSchema::with(FlatColumn::string('id')),
            new SchemaConverter()->toParquetSchema(schema(definition_from_type('id', type_numeric_string(), true))),
        );
    }
}
