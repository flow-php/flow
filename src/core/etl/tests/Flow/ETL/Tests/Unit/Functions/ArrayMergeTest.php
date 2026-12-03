<?php

declare(strict_types=1);

namespace Flow\ETL\Tests\Unit\Functions;

use Flow\ETL\Foundation\Exception\InvalidArgumentException;
use Flow\ETL\Functions\ArrayMerge;
use Flow\ETL\Functions\ReferenceResolver;
use Flow\ETL\Tests\Context\FunctionContext;
use Flow\ETL\Tests\FlowTestCase;
use Flow\Types\Exception\InvalidTypeException;

use function Flow\ETL\DSL\config;
use function Flow\ETL\DSL\flow_context;
use function Flow\ETL\DSL\int_schema;
use function Flow\ETL\DSL\list_schema;
use function Flow\ETL\DSL\lit;
use function Flow\ETL\DSL\map_schema;
use function Flow\ETL\DSL\ref;
use function Flow\ETL\DSL\schema;
use function Flow\Types\DSL\type_array;
use function Flow\Types\DSL\type_boolean;
use function Flow\Types\DSL\type_datetime;
use function Flow\Types\DSL\type_integer;
use function Flow\Types\DSL\type_list;
use function Flow\Types\DSL\type_map;
use function Flow\Types\DSL\type_string;

final class ArrayMergeTest extends FlowTestCase
{
    public function test_array_merge_in_strict_mode(): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessageIsOrContains('Expected type "array<mixed>", got "integer".');

        new FunctionContext(flow_context(config()))->eval(
            ref('a')->arrayMerge(ref('b')),
            ['a' => 1, 'b' => ['b' => 2]],
            schema(int_schema('a'), map_schema('b', type_map(type_string(), type_integer()))),
        );
    }

    public function test_array_merge_two_array_row_entries(): void
    {
        static::assertSame(
            ['a' => 1, 'b' => 2],
            new FunctionContext(flow_context())->eval(
                ref('a')->arrayMerge(ref('b')),
                ['a' => ['a' => 1], 'b' => ['b' => 2]],
                schema(
                    map_schema('a', type_map(type_string(), type_integer())),
                    map_schema('b', type_map(type_string(), type_integer())),
                ),
            ),
        );
    }

    public function test_array_merge_two_lit_functions(): void
    {
        static::assertSame(
            ['a' => 1, 'b' => 2],
            new FunctionContext(flow_context())->eval(new ArrayMerge(lit(['a' => 1]), lit(['b' => 2])), [], schema()),
        );
    }

    public function test_array_merge_when_left_side_is_not_an_array(): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessageIsOrContains('Expected type "array<mixed>", got "integer".');

        new FunctionContext(flow_context())->eval(
            ref('a')->arrayMerge(ref('b')),
            ['a' => 1, 'b' => ['b' => 2]],
            schema(int_schema('a'), map_schema('b', type_map(type_string(), type_integer()))),
        );
    }

    public function test_array_merge_when_right_side_is_not_an_array(): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessageIsOrContains('Expected type "array<mixed>", got "integer".');

        new FunctionContext(flow_context())->eval(
            ref('a')->arrayMerge(ref('b')),
            ['a' => ['a' => 1], 'b' => 2],
            schema(map_schema('a', type_map(type_string(), type_integer())), int_schema('b')),
        );
    }

    public function test_a_list_merged_with_a_map_declares_an_array(): void
    {
        static::assertEquals(
            type_array(),
            new ReferenceResolver()
                ->resolve(
                    ref('a')->arrayMerge(ref('b')),
                    schema(
                        list_schema('a', type_list(type_integer())),
                        map_schema('b', type_map(type_string(), type_integer())),
                    ),
                )
                ->returns(),
        );
    }

    public function test_lists_without_a_common_element_type_refuse_to_declare(): void
    {
        $this->expectException(InvalidTypeException::class);
        $this->expectExceptionMessageIsOrContains('Cannot combine types "boolean", "datetime"');

        new ReferenceResolver()
            ->resolve(
                ref('a')->arrayMerge(ref('b')),
                schema(list_schema('a', type_list(type_boolean())), list_schema('b', type_list(type_datetime()))),
            )
            ->returns();
    }

    public function test_array_merge_when_left_side_is_null(): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessageIsOrContains('ArrayMerge function requires two non-null arrays');

        new FunctionContext(flow_context())->eval(
            ref('a')->arrayMerge(ref('b')),
            ['a' => null, 'b' => ['b' => 2]],
            schema(
                map_schema('a', type_map(type_string(), type_integer()), nullable: true),
                map_schema('b', type_map(type_string(), type_integer())),
            ),
        );
    }
}
