<?php

declare(strict_types=1);

namespace Flow\ETL\Tests\Unit\Functions;

use Flow\ETL\Foundation\Exception\InvalidArgumentException;
use Flow\ETL\Foundation\Exception\SchemaMismatchException;
use Flow\ETL\Foundation\Exception\SchemaNotDerivableException;
use Flow\ETL\Functions\OnEach;
use Flow\ETL\Functions\OnEachElementSchema;
use Flow\ETL\Functions\ReferenceResolver;
use Flow\ETL\Functions\ScalarFunction;
use Flow\ETL\Tests\Context\DescribeRoundTrip;
use Flow\ETL\Tests\Context\FunctionContext;
use Flow\ETL\Tests\Context\ScalarFunctionFixtures;
use Flow\ETL\Tests\Double\CountingReturnsFunction;
use Flow\ETL\Tests\Double\FailingOnValuesFunction;
use Flow\ETL\Tests\Double\SpyBackend;
use Flow\ETL\Tests\FlowTestCase;
use Flow\ETL\Values\Column\PhpBackend;
use Generator;
use PHPUnit\Framework\Attributes\DataProvider;

use function Flow\ETL\DSL\array_to_rows;
use function Flow\ETL\DSL\definition_from_type;
use function Flow\ETL\DSL\flow_context;
use function Flow\ETL\DSL\int_schema;
use function Flow\ETL\DSL\list_schema;
use function Flow\ETL\DSL\lit;
use function Flow\ETL\DSL\map_schema;
use function Flow\ETL\DSL\ref;
use function Flow\ETL\DSL\schema;
use function Flow\ETL\DSL\str_schema;
use function Flow\ETL\DSL\structure_schema;
use function Flow\Types\DSL\structure_element;
use function Flow\Types\DSL\type_array;
use function Flow\Types\DSL\type_boolean;
use function Flow\Types\DSL\type_float;
use function Flow\Types\DSL\type_integer;
use function Flow\Types\DSL\type_list;
use function Flow\Types\DSL\type_map;
use function Flow\Types\DSL\type_optional;
use function Flow\Types\DSL\type_string;
use function Flow\Types\DSL\type_structure;
use function serialize;
use function substr_count;

final class OnEachTest extends FlowTestCase
{
    public function test_a_throwing_body_is_not_swallowed(): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessageIsOrContains('Expected type "string", got "integer"');

        new FunctionContext(flow_context())->eval(
            new ReferenceResolver()->resolve(
                ref('array')->onEach(ref('element')->upper()),
                schema(list_schema('array', type_list(type_integer()))),
            ),
            ['array' => [
                1,
                2,
                3,
            ]],
            schema(list_schema('array', type_list(type_integer()))),
        );
    }

    public function test_an_element_the_declared_type_refuses_is_not_swallowed(): void
    {
        $this->expectException(SchemaMismatchException::class);

        new FunctionContext(flow_context())->eval(
            new ReferenceResolver()->resolve(
                ref('array')->onEach(ref('element')->upper()),
                schema(list_schema('array', type_list(type_string()))),
            ),
            ['array' => [
                'a',
                null,
            ]],
            schema(list_schema('array', type_list(type_optional(type_string())))),
        );
    }

    public function test_executing_function_on_each_value_from_array(): void
    {
        static::assertSame(
            ['1', '2', '3', '4', '5'],
            new FunctionContext(flow_context())->eval(
                new ReferenceResolver()->resolve(
                    ref('array')->onEach(ref('element')->cast(type_string())),
                    schema(list_schema('array', type_list(type_integer()))),
                ),
                ['array' => [
                    1,
                    2,
                    3,
                    4,
                    5,
                ]],
                schema(list_schema('array', type_list(type_integer()))),
            ),
        );
    }

    public function test_executing_function_on_each_value_from_empty_array(): void
    {
        static::assertSame(
            [],
            new FunctionContext(flow_context())->eval(
                new ReferenceResolver()->resolve(
                    ref('array')->onEach(ref('element')->cast(type_string())),
                    schema(list_schema('array', type_list(type_integer()))),
                ),
                ['array' => []],
                schema(list_schema('array', type_list(type_integer()))),
            ),
        );
    }

    public function test_executing_function_on_each_value_with_preserving_keys(): void
    {
        static::assertSame(
            ['a' => '1', 'b' => '2', 'c' => '3', 'd' => '4', 'e' => '5'],
            new FunctionContext(flow_context())->eval(
                new ReferenceResolver()->resolve(
                    ref('array')->onEach(ref('element')->cast(type_string()), true),
                    schema(map_schema('array', type_map(type_string(), type_integer()))),
                ),
                ['array' => [
                    'a' => 1,
                    'b' => 2,
                    'c' => 3,
                    'd' => 4,
                    'e' => 5,
                ]],
                schema(map_schema('array', type_map(type_string(), type_integer()))),
            ),
        );
    }

    public function test_on_each_preserves_keys_by_default(): void
    {
        static::assertSame(
            ['a' => '1', 'b' => '2'],
            new FunctionContext(flow_context())->eval(
                new ReferenceResolver()->resolve(
                    new OnEach(ref('array'), ref('element')->cast(type_string())),
                    schema(map_schema('array', type_map(type_string(), type_integer()))),
                ),
                ['array' => ['a' => 1, 'b' => 2]],
                schema(map_schema('array', type_map(type_string(), type_integer()))),
            ),
        );
    }

    public function test_executing_function_on_each_value_without_preserving_keys(): void
    {
        static::assertSame(
            ['1', '2', '3', '4', '5'],
            new FunctionContext(flow_context())->eval(
                new ReferenceResolver()->resolve(
                    ref('array')->onEach(ref('element')->cast(type_string()), false),
                    schema(map_schema('array', type_map(type_string(), type_integer()))),
                ),
                ['array' => [
                    'a' => 1,
                    'b' => 2,
                    'c' => 3,
                    'd' => 4,
                    'e' => 5,
                ]],
                schema(map_schema('array', type_map(type_string(), type_integer()))),
            ),
        );
    }

    public function test_on_each_over_an_untyped_array_operand_is_refused(): void
    {
        // an ArrayType column is declared by a JsonDefinition, so this is what an untyped array
        // operand reaches on_each() as - either way it carries no element type
        $this->expectException(SchemaNotDerivableException::class);
        $this->expectExceptionMessageIsOrContains('the array operand declares "json", which has no element type');

        new FunctionContext(flow_context())->eval(
            new ReferenceResolver()->resolve(
                ref('array')->onEach(ref('element')->cast(type_string())),
                schema(definition_from_type('array', type_array())),
            ),
            ['array' => [
                1,
                2,
            ]],
            schema(list_schema('array', type_list(type_integer()))),
        );
    }

    public function test_the_element_schema_is_built_once_per_eval_not_once_per_element(): void
    {
        $operand = new CountingReturnsFunction(lit([1, 2, 3, 4, 5]), type_list(type_integer()));

        new FunctionContext(flow_context())->eval(
            new OnEach($operand, ref('element')->cast(type_string())),
            [],
            schema(),
        );

        static::assertSame(1, $operand->returnsCalls);
    }

    public function test_a_structure_operand_keeps_its_fields_typed_by_the_body(): void
    {
        static::assertSame(
            'structure{a: string, b: string}',
            new ReferenceResolver()
                ->resolve(
                    ref('structure')->onEach(ref('element')->cast(type_string())),
                    schema(structure_schema('structure', type_structure(['a' => type_integer(), 'b' => type_float()]))),
                )
                ->returns()
                ->toString(),
        );
    }

    public function test_an_interleaved_structure_operand_keeps_every_position_and_flag(): void
    {
        static::assertSame(
            'structure{z: string, a?: string, b: string}',
            new ReferenceResolver()
                ->resolve(
                    ref('structure')->onEach(ref('element')->cast(type_string())),
                    schema(structure_schema('structure', type_structure([
                        'z' => type_integer(),
                        'a' => structure_element('a', type_float(), optional: true),
                        'b' => type_integer(),
                    ]))),
                )
                ->returns()
                ->toString(),
        );
    }

    public function test_a_structure_operand_without_keys_declares_a_list_of_the_body_type(): void
    {
        static::assertSame(
            'list<string>',
            new ReferenceResolver()
                ->resolve(
                    ref('structure')->onEach(ref('element')->cast(type_string()), preserveKeys: false),
                    schema(structure_schema('structure', type_structure(['a' => type_integer()]))),
                )
                ->returns()
                ->toString(),
        );
    }

    public function test_a_map_operand_with_preserved_keys_declares_a_map_of_the_body_type(): void
    {
        static::assertSame(
            'map<string, string>',
            new ReferenceResolver()
                ->resolve(
                    ref('map')->onEach(ref('element')->cast(type_string())),
                    schema(map_schema('map', type_map(type_string(), type_integer()))),
                )
                ->returns()
                ->toString(),
        );
    }

    public function test_a_structure_with_non_unifying_fields_refuses_to_declare(): void
    {
        $this->expectException(SchemaNotDerivableException::class);

        new ReferenceResolver()
            ->resolve(
                ref('structure')->onEach(ref('element')->cast(type_string())),
                schema(structure_schema('structure', type_structure([
                    'a' => type_boolean(),
                    'b' => type_list(type_integer()),
                ]))),
            )
            ->returns();
    }

    #[DataProvider('bodies_holding_an_expand')]
    public function test_an_expand_in_the_body_is_refused_when_the_expression_is_built(ScalarFunction $body): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessageIsOrContains(
            'onEach() cannot contain array_expand(), it turns one row into many rows. Expand with withColumn() first, then use the new column.',
        );

        ref('lists')->onEach($body);
    }

    /**
     * @return Generator<string, array{ScalarFunction}>
     */
    public static function bodies_holding_an_expand(): Generator
    {
        yield 'at the root' => [ref('element')->expand()];
        yield 'nested' => [ref('element')->expand()->equals(lit('x'))];
    }

    public function test_a_null_array_is_refused(): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessageIsOrContains('OnEach requires non-null array');

        new FunctionContext(flow_context())->eval(
            ref('tags')->onEach(ref('element')),
            ['tags' => null],
            schema(str_schema('tags', nullable: true)),
        );
    }

    public function test_with_children_keeps_the_element_schema(): void
    {
        $elementSchema = new OnEachElementSchema();
        // two stateless instances are equal, but serialize() names an instance it already wrote only by back-reference
        static::assertSame(1, substr_count(serialize([
            $elementSchema,
            new OnEach(ref('a'), ref('element'), true, $elementSchema)->withChildren([ref('b')]),
        ]), 'OnEachElementSchema'));
    }

    public function test_the_body_is_bound_once_per_node_not_once_per_batch(): void
    {
        $operand = new CountingReturnsFunction(lit([1, 2]), type_list(type_integer()));
        $onEach = new OnEach($operand, ref('element')->cast(type_string()));
        $rows = array_to_rows([['id' => 1]], schema(int_schema('id')));

        static::assertSame([['1', '2']], $onEach->eval($rows, flow_context()->backend())->values());
        static::assertSame([['1', '2']], $onEach->eval($rows, flow_context()->backend())->values());
        static::assertSame(1, $operand->returnsCalls);
    }

    public function test_the_element_batch_is_built_by_the_configured_backend(): void
    {
        $backend = new SpyBackend();
        $rows = array_to_rows([['l' => [1, 2]]], schema(list_schema('l', type_list(type_integer()))));

        static::assertSame(
            [['1', '2']],
            new ReferenceResolver()
                ->resolve(new OnEach(ref('l'), ref('element')->cast(type_string())), $rows->schema())
                ->eval($rows, $backend)
                ->values(),
        );
        static::assertGreaterThanOrEqual(1, $backend->builders());
    }

    public function test_the_function_evaluates_once_per_batch(): void
    {
        $spy = new FailingOnValuesFunction(ref('element'));
        $rows = array_to_rows([
            ['l' => [1, 2]],
            ['l' => [3]],
            ['l' => []],
        ], schema(list_schema('l', type_list(type_integer()))));

        static::assertSame(
            [[1, 2], [3], []],
            new ReferenceResolver()
                ->resolve(new OnEach(ref('l'), $spy), $rows->schema())
                ->eval($rows, flow_context()->backend())
                ->values(),
        );
        static::assertSame(1, $spy->evals);
    }

    public function test_describe_round_trips(): void
    {
        $context = new FunctionContext();
        $function = new OnEach(ref('list'), ref('element')->upper(), false);
        $rebuilt = DescribeRoundTrip::rebuilt($function);
        $rows = ScalarFunctionFixtures::rows(new PhpBackend());
        $schema = ScalarFunctionFixtures::schema();

        static::assertSame($context->exported($function, $rows, $schema), $context->exported($rebuilt, $rows, $schema));
    }

    public function test_a_string_map_keeps_its_integer_keys(): void
    {
        static::assertSame(
            [1 => 'X', 'b' => 'Y'],
            new FunctionContext(flow_context())->eval(
                ref('map')->onEach(ref('element')->upper()),
                ['map' => [1 => 'x', 'b' => 'y']],
                schema(map_schema('map', type_map(type_string(), type_string()))),
            ),
        );
    }
}
