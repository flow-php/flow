<?php

declare(strict_types=1);

namespace Flow\ETL\Tests\Unit\Functions;

use Flow\ArrayDot\Exception\InvalidPathException;
use Flow\ETL\Foundation\Exception\EvaluationException;
use Flow\ETL\Foundation\Exception\InvalidArgumentException;
use Flow\ETL\Functions\ArrayGetCollection;
use Flow\ETL\Tests\Context\DescribeRoundTrip;
use Flow\ETL\Tests\Context\FunctionContext;
use Flow\ETL\Tests\Context\ScalarFunctionFixtures;
use Flow\ETL\Tests\FlowTestCase;
use Flow\ETL\Tests\Mother\RowsMother;
use Flow\ETL\Values\Column\PhpBackend;
use PHPUnit\Framework\Attributes\TestWith;

use function Flow\ETL\DSL\array_get_collection;
use function Flow\ETL\DSL\array_get_collection_first;
use function Flow\ETL\DSL\config;
use function Flow\ETL\DSL\flow_context;
use function Flow\ETL\DSL\int_schema;
use function Flow\ETL\DSL\json_schema;
use function Flow\ETL\DSL\list_schema;
use function Flow\ETL\DSL\lit;
use function Flow\ETL\DSL\map_schema;
use function Flow\ETL\DSL\ref;
use function Flow\ETL\DSL\schema;
use function Flow\ETL\DSL\structure_get_collection;
use function Flow\ETL\DSL\structure_get_collection_first;
use function Flow\Types\DSL\type_boolean;
use function Flow\Types\DSL\type_integer;
use function Flow\Types\DSL\type_list;
use function Flow\Types\DSL\type_map;
use function Flow\Types\DSL\type_string;
use function Flow\Types\DSL\type_structure;

final class ArrayGetCollectionTest extends FlowTestCase
{
    public function test_array_get_collection_in_strict_mode(): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessageIsOrContains('ArrayGetCollection function failed to evaluate parameters');

        new FunctionContext(flow_context(config()))->eval(
            array_get_collection(ref('invalid_entry'), ['id']),
            ['invalid_entry' => 1],
            schema(int_schema('invalid_entry')),
        );
    }

    public function test_for_not_array_entry(): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessageIsOrContains('ArrayGetCollection function failed to evaluate parameters.');

        new FunctionContext(flow_context())->eval(
            array_get_collection(ref('invalid_entry'), ['id']),
            ['invalid_entry' => 1],
            schema(int_schema('invalid_entry')),
        );
    }

    public function test_null_keys_are_refused(): void
    {
        try {
            new FunctionContext(flow_context())->eval(
                array_get_collection(ref('array_entry'), ref('keys')),
                ['array_entry' => [['id' => 1]], 'keys' => null],
                schema(
                    list_schema('array_entry', type_list(type_structure(['id' => type_integer()]))),
                    list_schema('keys', type_list(type_string()), nullable: true),
                ),
            );
            static::fail('expected an EvaluationException');
        } catch (EvaluationException $e) {
            static::assertSame(
                'ArrayGetCollection function requires non-null array, index, and keys',
                $e->getPrevious()?->getPrevious()?->getMessage(),
            );
        }
    }

    public function test_getting_keys_from_simple_array(): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessageIsOrContains('ArrayGetCollection function failed to evaluate parameters.');

        $rows = RowsMother::arrayColumn();

        new FunctionContext(flow_context())->eval(
            array_get_collection(ref('array_entry'), ['id']),
            $rows->values(0),
            $rows->schema(),
        );
    }

    public function test_getting_specific_keys_from_collection_of_array(): void
    {
        static::assertEquals(
            [
                ['id' => 1, 'status' => 'PENDING'],
                ['id' => 2, 'status' => 'NEW'],
            ],
            new FunctionContext(flow_context())->eval(
                array_get_collection(ref('array_entry'), ['id', 'status']),
                [
                    'array_entry' => [
                        [
                            'id' => 1,
                            'status' => 'PENDING',
                            'enabled' => true,
                            'array' => ['foo' => 'bar'],
                        ],
                        [
                            'id' => 2,
                            'status' => 'NEW',
                            'enabled' => true,
                            'array' => ['foo' => 'bar'],
                        ],
                    ],
                ],
                schema(list_schema(
                    'array_entry',
                    type_list(type_structure([
                        'id' => type_integer(),
                        'status' => type_string(),
                        'enabled' => type_boolean(),
                        'array' => type_structure(['foo' => type_string()]),
                    ])),
                )),
            ),
        );
    }

    public function test_getting_specific_keys_from_first_element_in_collection_of_array(): void
    {
        static::assertEquals(
            [
                'parent_id' => 1,
            ],
            new FunctionContext(flow_context())->eval(
                ref('array_entry')->arrayGetCollectionFirst('parent_id'),
                [
                    'array_entry' => [
                        [
                            'parent_id' => 1,
                            'id' => 1,
                            'status' => 'PENDING',
                            'enabled' => true,
                            'array' => ['foo' => 'bar'],
                        ],
                        [
                            'parent_id' => 1,
                            'id' => 2,
                            'status' => 'NEW',
                            'enabled' => true,
                            'array' => ['foo' => 'bar'],
                        ],
                    ],
                ],
                schema(list_schema(
                    'array_entry',
                    type_list(type_structure([
                        'parent_id' => type_integer(),
                        'id' => type_integer(),
                        'status' => type_string(),
                        'enabled' => type_boolean(),
                        'array' => type_structure(['foo' => type_string()]),
                    ])),
                )),
            ),
        );
    }

    public function test_getting_specific_keys_from_first_element_in_collection_of_array_when_first_index_does_not_exists(): void
    {
        static::assertEquals(
            [
                'parent_id' => 1,
            ],
            new FunctionContext(flow_context())->eval(
                array_get_collection_first(ref('array_entry'), 'parent_id'),
                [
                    'array_entry' => [
                        2 => [
                            'parent_id' => 1,
                            'id' => 1,
                            'status' => 'PENDING',
                            'enabled' => true,
                            'array' => ['foo' => 'bar'],
                        ],
                        3 => [
                            'parent_id' => 1,
                            'id' => 2,
                            'status' => 'NEW',
                            'enabled' => true,
                            'array' => ['foo' => 'bar'],
                        ],
                    ],
                ],
                schema(map_schema('array_entry', type_map(type_integer(), type_structure([
                    'parent_id' => type_integer(),
                    'id' => type_integer(),
                    'status' => type_string(),
                    'enabled' => type_boolean(),
                    'array' => type_structure(['foo' => type_string()]),
                ])))),
            ),
        );
    }

    /**
     * @param list<string> $keys
     * @param list<array<array-key, mixed>> $collection
     * @param list<array<array-key, mixed>> $expected
     */
    #[TestWith([['a.b', 'c'], [['a.b' => 1, 'c' => 2]], [['a.b' => 1, 'c' => 2]]])]
    #[TestWith([['k,l'], [['k,l' => 1]], [['k,l' => 1]]])]
    #[TestWith([['a.b'], [['a' => ['b' => 1]]], [['a.b' => null]]])]
    public function test_keys_are_literal_keys(array $keys, array $collection, array $expected): void
    {
        static::assertSame($expected, new FunctionContext(flow_context())->eval(
            array_get_collection(ref('array_entry'), $keys),
            [
                'array_entry' => $collection,
            ],
            schema(json_schema('array_entry')),
        ));
    }

    public function test_a_non_scalar_key_fails(): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessageIsOrContains('ArrayGetCollection function failed to evaluate parameters.');

        new FunctionContext(flow_context())->eval(array_get_collection(ref('array_entry'), [[
            'x',
        ]]), ['array_entry' => [['x' => 1]]], schema(list_schema('array_entry', type_list(type_structure(['x' => type_integer()])))));
    }

    public function test_an_empty_element_reads_null_keys(): void
    {
        static::assertSame(
            [['id' => null], ['id' => null]],
            new FunctionContext(flow_context())->eval(
                array_get_collection(ref('array_entry'), ['id']),
                [
                    'array_entry' => [['name' => 'a'], []],
                ],
                schema(json_schema('array_entry')),
            ),
        );
    }

    public function test_structure_get_collection_is_an_alias_of_array_get_collection(): void
    {
        static::assertEquals(
            array_get_collection(ref('array_entry'), ['id']),
            structure_get_collection(ref('array_entry'), ['id']),
        );
    }

    public function test_structure_get_collection_first_is_an_alias_of_array_get_collection_first(): void
    {
        static::assertEquals(
            array_get_collection_first(ref('array_entry'), 'id', 'name'),
            structure_get_collection_first(ref('array_entry'), 'id', 'name'),
        );
    }

    public function test_describe_round_trips(): void
    {
        $context = new FunctionContext();
        $function = new ArrayGetCollection(ref('list_of_structs'), lit(['field']), lit('*'));
        $rebuilt = DescribeRoundTrip::rebuilt($function);
        $rows = ScalarFunctionFixtures::rows(new PhpBackend());
        $schema = ScalarFunctionFixtures::schema();

        static::assertSame($context->exported($function, $rows, $schema), $context->exported($rebuilt, $rows, $schema));
    }

    public function test_a_null_array_with_keys_is_refused(): void
    {
        try {
            new FunctionContext(flow_context())->eval(
                array_get_collection(ref('array_entry'), ['id']),
                ['array_entry' => null],
                schema(json_schema('array_entry', nullable: true)),
            );
            static::fail('expected an EvaluationException');
        } catch (EvaluationException $e) {
            static::assertSame(0, $e->getPrevious()?->getCode());
            static::assertSame(
                'ArrayGetCollection function requires non-null array, index, and keys',
                $e->getPrevious()->getPrevious()?->getMessage(),
            );
        }
    }

    public function test_an_index_of_several_steps_walks_each_step(): void
    {
        static::assertSame(
            [['id' => 1], ['id' => 2]],
            new FunctionContext(flow_context())->eval(
                new ArrayGetCollection(ref('array_entry'), lit(['id']), lit('items.*')),
                ['array_entry' => ['items' => [['id' => 1, 'name' => 'a'], ['id' => 2, 'name' => 'b']]]],
                schema(json_schema('array_entry')),
            ),
        );
    }

    public function test_an_invalid_index_path_keeps_the_path_failure(): void
    {
        try {
            new FunctionContext(flow_context())->eval(
                new ArrayGetCollection(ref('array_entry'), lit(['id']), lit('items.{id}')),
                ['array_entry' => ['items' => [['id' => 1]]]],
                schema(json_schema('array_entry')),
            );
            static::fail('expected an EvaluationException');
        } catch (EvaluationException $e) {
            $evaluation = $e->getPrevious();
            $path = $evaluation?->getPrevious();
            static::assertSame(0, $evaluation?->getCode());
            static::assertSame('ArrayGetCollection function failed to get values from array.', $path?->getMessage());
            static::assertSame(0, $path->getCode());
            static::assertInstanceOf(InvalidPathException::class, $path->getPrevious());
        }
    }
}
