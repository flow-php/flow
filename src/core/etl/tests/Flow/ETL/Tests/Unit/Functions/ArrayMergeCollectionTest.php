<?php

declare(strict_types=1);

namespace Flow\ETL\Tests\Unit\Functions;

use Flow\ETL\Foundation\Exception\InvalidArgumentException;
use Flow\ETL\Foundation\Exception\SchemaNotDerivableException;
use Flow\ETL\Functions\ReferenceResolver;
use Flow\ETL\Tests\Context\FunctionContext;
use Flow\ETL\Tests\FlowTestCase;
use PHPUnit\Framework\Attributes\TestWith;

use function Flow\ETL\DSL\array_merge_collection;
use function Flow\ETL\DSL\config;
use function Flow\ETL\DSL\flow_context;
use function Flow\ETL\DSL\int_schema;
use function Flow\ETL\DSL\json_schema;
use function Flow\ETL\DSL\list_schema;
use function Flow\ETL\DSL\map_schema;
use function Flow\ETL\DSL\ref;
use function Flow\ETL\DSL\schema;
use function Flow\Types\DSL\structure_element;
use function Flow\Types\DSL\type_integer;
use function Flow\Types\DSL\type_list;
use function Flow\Types\DSL\type_map;
use function Flow\Types\DSL\type_string;
use function Flow\Types\DSL\type_structure;

final class ArrayMergeCollectionTest extends FlowTestCase
{
    public function test_array_merge_collection_in_strict_mode_with_non_array(): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessageIsOrContains('Expected type "array<mixed>", got "integer".');

        new FunctionContext(flow_context(config()))->eval(
            array_merge_collection(ref('invalid_entry')),
            ['invalid_entry' => 1],
            schema(int_schema('invalid_entry')),
        );
    }

    public function test_array_merge_collection_in_strict_mode_with_non_array_elements(): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessageIsOrContains('ArrayMergeCollection function requires array elements to be arrays');

        new FunctionContext(flow_context(config()))->eval(
            array_merge_collection(ref('array_entry')),
            [
                'array_entry' => [
                    ['foo' => 'bar'],
                    1,
                ],
            ],
            schema(json_schema('array_entry')),
        );
    }

    public function test_attempt_of_merging_collection_where_not_every_element_is_array(): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessageIsOrContains('ArrayMergeCollection function requires array elements to be arrays');

        new FunctionContext(flow_context())->eval(
            array_merge_collection(ref('array_entry')),
            [
                'array_entry' => [
                    ['foo' => 'bar'],
                    1,
                ],
            ],
            schema(json_schema('array_entry')),
        );
    }

    public function test_for_not_array_entry(): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessageIsOrContains('Expected type "array<mixed>", got "integer".');

        new FunctionContext(flow_context())->eval(
            array_merge_collection(ref('invalid_entry')),
            ['invalid_entry' => 1],
            schema(int_schema('invalid_entry')),
        );
    }

    public function test_merging_collection_of_arrays(): void
    {
        static::assertEquals(
            [1, 2],
            new FunctionContext(flow_context())->eval(
                array_merge_collection(ref('array_entry')),
                [
                    'array_entry' => [
                        [
                            1,
                        ],
                        [
                            2,
                        ],
                        [],
                    ],
                ],
                schema(list_schema('array_entry', type_list(type_list(type_integer())))),
            ),
        );
    }

    public function test_merging_a_string_keyed_collection(): void
    {
        static::assertSame(
            [1, 2],
            new FunctionContext(flow_context())->eval(
                array_merge_collection(ref('array_entry')),
                ['array_entry' => ['a' => [1], 'b' => [2]]],
                schema(map_schema('array_entry', type_map(type_string(), type_list(type_integer())))),
            ),
        );
    }

    public function test_a_list_of_structures_declares_the_structure(): void
    {
        static::assertSame(
            'structure{a?: integer}',
            new ReferenceResolver()
                ->resolve(
                    ref('collection')->arrayMergeCollection(),
                    schema(list_schema(
                        'collection',
                        type_list(type_structure(['a' => structure_element('a', type_integer(), optional: true)])),
                    )),
                )
                ->returns()
                ->toString(),
        );
    }

    public function test_an_interleaved_structure_keeps_its_order_and_every_field_comes_out_optional(): void
    {
        static::assertSame(
            'structure{z?: integer, a?: string, b?: integer}',
            new ReferenceResolver()
                ->resolve(
                    ref('collection')->arrayMergeCollection(),
                    schema(list_schema(
                        'collection',
                        type_list(type_structure([
                            'z' => type_integer(),
                            'a' => structure_element('a', type_string(), optional: true),
                            'b' => type_integer(),
                        ])),
                    )),
                )
                ->returns()
                ->toString(),
        );
    }

    /**
     * @param list<array<array-key, string>> $maps
     * @param array<array-key, string> $expected
     */
    #[TestWith([[[7 => 'x', 1 => 'y'], [1 => 'q', 3 => 'z']], [7 => 'x', 1 => 'q', 3 => 'z'], false])]
    #[TestWith([[[1 => 'x', 'b' => 'y'], ['b' => 'q', 7 => 'z']], [1 => 'x', 'b' => 'q', 7 => 'z'], true])]
    #[TestWith([[], [], false])]
    #[TestWith([[], [], true])]
    public function test_a_list_of_maps_merges_by_key(array $maps, array $expected, bool $textKeys): void
    {
        $type = type_map($textKeys ? type_string() : type_integer(), type_string());
        $schema = schema(list_schema('collection', type_list($type)));

        static::assertEquals(
            $type,
            new ReferenceResolver()
                ->resolve(ref('collection')->arrayMergeCollection(), $schema)
                ->returns(),
        );
        static::assertSame($expected, new FunctionContext(flow_context())->eval(
            ref('collection')->arrayMergeCollection(),
            ['collection' => $maps],
            $schema,
        ));
    }

    public function test_a_list_of_structures_merges_by_field(): void
    {
        static::assertSame(
            ['a' => 2],
            new FunctionContext(flow_context())->eval(
                ref('collection')->arrayMergeCollection(),
                ['collection' => [['a' => 1], ['a' => 2]]],
                schema(list_schema('collection', type_list(type_structure(['a' => type_integer()])))),
            ),
        );
    }

    public function test_a_list_of_scalars_is_refused(): void
    {
        $this->expectException(SchemaNotDerivableException::class);
        $this->expectExceptionMessageIsOrContains(
            'the array operand declares "list<integer>", which is not a list of lists, maps or structures',
        );

        new ReferenceResolver()
            ->resolve(
                ref('collection')->arrayMergeCollection(),
                schema(list_schema('collection', type_list(type_integer()))),
            )
            ->returns();
    }
}
