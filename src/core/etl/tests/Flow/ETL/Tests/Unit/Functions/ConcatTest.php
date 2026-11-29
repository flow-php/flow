<?php

declare(strict_types=1);

namespace Flow\ETL\Tests\Unit\Functions;

use Flow\ETL\Functions\Concat;
use Flow\ETL\Tests\Context\DescribeRoundTrip;
use Flow\ETL\Tests\Context\FunctionContext;
use Flow\ETL\Tests\Context\ScalarFunctionFixtures;
use Flow\ETL\Tests\FlowTestCase;
use Flow\ETL\Values\Column\PhpBackend;

use function array_is_list;
use function Flow\ETL\DSL\concat;
use function Flow\ETL\DSL\flow_context;
use function Flow\ETL\DSL\list_schema;
use function Flow\ETL\DSL\lit;
use function Flow\ETL\DSL\ref;
use function Flow\ETL\DSL\schema;
use function Flow\ETL\DSL\str_schema;
use function Flow\Types\DSL\type_list;
use function Flow\Types\DSL\type_string;

final class ConcatTest extends FlowTestCase
{
    public function test_children_of_named_parts_are_a_list(): void
    {
        static::assertTrue(array_is_list((new Concat(...['p' => 'a', 'q' => lit('b')]))->children()));
    }

    public function test_concat_arrays(): void
    {
        static::assertSame('["a"]["b","c"]', (new FunctionContext(flow_context()))->eval(
            concat(ref('array_1'), ref('array_2')),
            [
                'array_1' => ['a'],
                'array_2' => ['b', 'c'],
            ],
            schema(list_schema('array_1', type_list(type_string())), list_schema('array_2', type_list(type_string()))),
        ));
    }

    public function test_concat_different_types_of_values(): void
    {
        static::assertSame('1abc["a","b"]', (new FunctionContext(flow_context()))->eval(
            concat(lit(1), lit('a'), lit('b'), lit('c'), lit(['a', 'b'])),
            [],
            schema(),
        ));
    }

    public function test_concat_string_values(): void
    {
        static::assertSame('abc', (new FunctionContext(flow_context()))->eval(
            concat(lit('a'), lit('b'), lit('c')),
            [],
            schema(),
        ));
    }

    public function test_concat_skips_nulls(): void
    {
        static::assertSame('ac', (new FunctionContext(flow_context()))->eval(
            concat(ref('a'), ref('b'), lit('c')),
            ['a' => 'a', 'b' => null],
            schema(str_schema('a'), str_schema('b', true)),
        ));
    }

    public function test_concat_without_arguments_is_an_empty_string(): void
    {
        static::assertSame('', (new FunctionContext(flow_context()))->eval(concat(), [], schema()));
    }

    public function test_concat_without_arguments_gives_one_empty_string_per_row(): void
    {
        $context = new FunctionContext(flow_context());

        static::assertSame([], $context->column(concat(), [], schema())->values());
        static::assertSame(
            ['', ''],
            $context->column(concat(), [['a' => 'x'], ['a' => 'y']], schema(str_schema('a')))->values(),
        );
    }

    public function test_string_parts_are_literals(): void
    {
        static::assertSame('ab', (new FunctionContext(flow_context()))->eval(concat('a', lit('b')), [], schema()));
    }

    public function test_describe_round_trips(): void
    {
        $context = new FunctionContext();
        $function = new Concat(ref('string'), lit('-'), ref('integer'));
        $rebuilt = DescribeRoundTrip::rebuilt($function);
        $rows = ScalarFunctionFixtures::rows(new PhpBackend());
        $schema = ScalarFunctionFixtures::schema();

        static::assertSame($context->exported($function, $rows, $schema), $context->exported($rebuilt, $rows, $schema));
    }
}
