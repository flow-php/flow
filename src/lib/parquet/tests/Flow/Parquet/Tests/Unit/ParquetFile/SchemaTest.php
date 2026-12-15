<?php

declare(strict_types=1);

namespace Flow\Parquet\Tests\Unit\ParquetFile;

use Flow\Parquet\Exception\InvalidArgumentException;
use Flow\Parquet\ParquetFile\Schema;
use Flow\Parquet\ParquetFile\Schema\FlatColumn;
use Flow\Parquet\ParquetFile\Schema\ListElement;
use Flow\Parquet\ParquetFile\Schema\NestedColumn;
use Flow\Parquet\ParquetFile\Schema\Repetition;
use Flow\Parquet\ThriftModel\SchemaElement;
use PHPUnit\Framework\TestCase;

use function array_map;

final class SchemaTest extends TestCase
{
    public function test_calculating_repetition_and_definition_for_data_structure_used_in_dremel_paper(): void
    {
        $schema = Schema::with(
            FlatColumn::int32('DocId', Repetition::REQUIRED),
            NestedColumn::list('Links', ListElement::structure([
                FlatColumn::int32('Backward', Repetition::OPTIONAL),
                FlatColumn::int32('Forward', Repetition::OPTIONAL),
            ])),
            NestedColumn::list(
                'Name',
                ListElement::structure([
                    NestedColumn::list(
                        'Language',
                        ListElement::structure([
                            FlatColumn::string('Code', Repetition::REQUIRED),
                            FlatColumn::string('Country'),
                        ]),
                        Repetition::OPTIONAL,
                    ),
                    FlatColumn::string('Url', Repetition::OPTIONAL),
                ]),
                Repetition::OPTIONAL,
            ),
        );

        static::assertSame(0, $schema->get('DocId')->maxRepetitionsLevel());
        static::assertSame(0, $schema->get('DocId')->maxDefinitionsLevel());

        static::assertSame(0, $schema->get('Links')->maxRepetitionsLevel());
        static::assertSame(1, $schema->get('Links')->maxDefinitionsLevel());

        static::assertSame(1, $schema->get('Links.list.element.Backward')->maxRepetitionsLevel());
        static::assertSame(4, $schema->get('Links.list.element.Backward')->maxDefinitionsLevel());

        static::assertSame(1, $schema->get('Links.list.element.Forward')->maxRepetitionsLevel());
        static::assertSame(4, $schema->get('Links.list.element.Forward')->maxDefinitionsLevel());

        static::assertSame(2, $schema->get('Name.list.element.Language.list.element.Code')->maxRepetitionsLevel());
        static::assertSame(6, $schema->get('Name.list.element.Language.list.element.Code')->maxDefinitionsLevel());

        static::assertSame(2, $schema->get('Name.list.element.Language.list.element.Country')->maxRepetitionsLevel());
        static::assertSame(7, $schema->get('Name.list.element.Language.list.element.Country')->maxDefinitionsLevel());

        static::assertSame(1, $schema->get('Name.list.element.Url')->maxRepetitionsLevel());
        static::assertSame(4, $schema->get('Name.list.element.Url')->maxDefinitionsLevel());
    }

    public function test_calculating_repetition_and_definition_for_nested_fields(): void
    {
        $schema = Schema::with(
            FlatColumn::int32('int'),
            NestedColumn::struct('nested', [
                FlatColumn::int32('int'),
                FlatColumn::string('strings'),
                NestedColumn::struct('nested', [
                    FlatColumn::boolean('bool'),
                ]),
                NestedColumn::list('list_of_ints', ListElement::int32()),
            ]),
        );

        static::assertSame(1, $schema->get('int')->maxDefinitionsLevel());
        static::assertSame(0, $schema->get('int')->maxRepetitionsLevel());
        static::assertSame(2, $schema->get('nested.int')->maxDefinitionsLevel());
        static::assertSame(0, $schema->get('nested.int')->maxRepetitionsLevel());
        static::assertSame(3, $schema->get('nested.nested.bool')->maxDefinitionsLevel());
        static::assertSame(0, $schema->get('nested.nested.bool')->maxRepetitionsLevel());
        static::assertSame(4, $schema->get('nested.list_of_ints.list.element')->maxDefinitionsLevel());
        static::assertSame(1, $schema->get('nested.list_of_ints.list.element')->maxRepetitionsLevel());
    }

    public function test_converting_schema_to_thrift(): void
    {
        $schema = Schema::with(
            FlatColumn::int32('int'),
            NestedColumn::struct('nested', [
                FlatColumn::int32('int'),
                FlatColumn::string('strings'),
                NestedColumn::struct('nested', [
                    FlatColumn::boolean('bool'),
                ]),
                NestedColumn::list('list_of_ints', ListElement::int32()),
            ]),
        );
        static::assertCount(10, $schema->toThrift());
        static::assertSame(
            [
                'schema',
                'int',
                'nested',
                'int',
                'strings',
                'nested',
                'bool',
                'list_of_ints',
                'list',
                'element',
            ],
            array_map(static fn(SchemaElement $e) => $e->name, $schema->toThrift()),
        );
    }

    public function test_flattening_schema_to_receive_simple_array_of_flat_columns(): void
    {
        $schema = Schema::with(NestedColumn::struct('struct_deeply_nested', [
            NestedColumn::struct('struct_0', [
                FlatColumn::int32('int'),
                NestedColumn::struct('struct_1', [
                    FlatColumn::string('string'),
                    NestedColumn::struct('struct_2', [
                        FlatColumn::boolean('bool'),
                        NestedColumn::struct('struct_3', [
                            FlatColumn::float('float'),
                            NestedColumn::struct('struct_4', [
                                FlatColumn::string('string'),
                                FlatColumn::json('json'),
                            ]),
                        ]),
                    ]),
                ]),
            ]),
        ]));

        foreach ($schema->columnsFlat() as $column) {
            static::assertInstanceOf(FlatColumn::class, $column);
        }
    }

    public function test_a_schema_root_without_a_name_is_corrupt(): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessageIsOrContains(
            'Parquet SchemaElement has no required field "name", the file footer is corrupt',
        );

        Schema::fromThrift([
            new SchemaElement(['num_children' => 1]),
            new SchemaElement(['name' => 'id', 'type' => 2, 'repetition_type' => 1]),
        ]);
    }
}
