<?php

declare(strict_types=1);

namespace Flow\ETL\Tests\Unit\Functions;

use Flow\ETL\Foundation\Exception\InvalidArgumentException;
use Flow\ETL\Foundation\Exception\SchemaNotDerivableException;
use Flow\ETL\Functions\ReferenceResolver;
use Flow\ETL\Tests\Context\FunctionContext;
use Flow\ETL\Tests\FlowTestCase;

use function Flow\ETL\DSL\config;
use function Flow\ETL\DSL\flow_context;
use function Flow\ETL\DSL\map_schema;
use function Flow\ETL\DSL\ref;
use function Flow\ETL\DSL\schema;
use function Flow\ETL\DSL\str_schema;
use function Flow\ETL\DSL\structure_schema;
use function Flow\Types\DSL\type_boolean;
use function Flow\Types\DSL\type_integer;
use function Flow\Types\DSL\type_list;
use function Flow\Types\DSL\type_map;
use function Flow\Types\DSL\type_string;
use function Flow\Types\DSL\type_structure;

final class ArrayValuesTest extends FlowTestCase
{
    public function test_array_values(): void
    {
        static::assertSame(
            [1, 2],
            new FunctionContext(flow_context())->eval(
                ref('map')->arrayValues(),
                ['map' => [
                    'a' => 1,
                    'b' => 2,
                ]],
                schema(map_schema('map', type_map(type_string(), type_integer()))),
            ),
        );
    }

    public function test_array_values_in_strict_mode(): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessageIsOrContains('Expected type "array<mixed>", got "string".');

        new FunctionContext(flow_context(config()))->eval(
            ref('map')->arrayValues(),
            ['map' => 'test'],
            schema(str_schema('map')),
        );
    }

    public function test_array_values_on_non_array(): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessageIsOrContains('Expected type "array<mixed>", got "string".');

        new FunctionContext(flow_context())->eval(
            ref('map')->arrayValues(),
            ['map' => 'test'],
            schema(str_schema('map')),
        );
    }

    public function test_a_structure_operand_declares_the_unified_field_type(): void
    {
        static::assertSame(
            'list<integer>',
            new ReferenceResolver()
                ->resolve(
                    ref('structure')->arrayValues(),
                    schema(structure_schema('structure', type_structure([
                        'a' => type_integer(),
                        'b' => type_integer(),
                    ]))),
                )
                ->returns()
                ->toString(),
        );
    }

    public function test_a_structure_whose_fields_do_not_unify_refuses_to_declare(): void
    {
        $this->expectException(SchemaNotDerivableException::class);

        new ReferenceResolver()
            ->resolve(
                ref('structure')->arrayValues(),
                schema(structure_schema('structure', type_structure([
                    'a' => type_boolean(),
                    'b' => type_list(type_integer()),
                ]))),
            )
            ->returns();
    }

    public function test_array_values_on_null(): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessageIsOrContains('ArrayValues function requires non-null array');

        new FunctionContext(flow_context())->eval(
            ref('map')->arrayValues(),
            ['map' => null],
            schema(map_schema('map', type_map(type_string(), type_integer()), nullable: true)),
        );
    }

    public function test_a_map_operand_declares_the_map_value_type(): void
    {
        static::assertSame(
            'list<integer>',
            new ReferenceResolver()
                ->resolve(ref('map')->arrayValues(), schema(map_schema('map', type_map(type_string(), type_integer()))))
                ->returns()
                ->toString(),
        );
    }

    public function test_a_scalar_operand_refuses_to_declare(): void
    {
        $this->expectException(SchemaNotDerivableException::class);
        $this->expectExceptionMessageIsOrContains('the array operand declares "string", which has no element type');

        new ReferenceResolver()
            ->resolve(ref('map')->arrayValues(), schema(str_schema('map')))
            ->returns();
    }
}
