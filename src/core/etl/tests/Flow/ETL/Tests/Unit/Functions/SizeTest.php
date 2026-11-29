<?php

declare(strict_types=1);

namespace Flow\ETL\Tests\Unit\Functions;

use Flow\ETL\Tests\Context\FunctionContext;
use Flow\ETL\Tests\FlowTestCase;

use function Flow\ETL\DSL\flow_context;
use function Flow\ETL\DSL\list_schema;
use function Flow\ETL\DSL\lit;
use function Flow\ETL\DSL\ref;
use function Flow\ETL\DSL\schema;
use function Flow\ETL\DSL\size;
use function Flow\ETL\DSL\str_schema;
use function Flow\Types\DSL\type_integer;
use function Flow\Types\DSL\type_list;

final class SizeTest extends FlowTestCase
{
    public function test_size_expression_on_array_value(): void
    {
        static::assertSame(3, (new FunctionContext(flow_context()))->eval(
            size(lit(['foo', 'bar', 'baz'])),
            [],
            schema(),
        ));
    }

    public function test_every_string_row_gives_its_length(): void
    {
        static::assertSame(
            [1, 2],
            (new FunctionContext(flow_context()))
                ->column(size(ref('v')), [['v' => 'a'], ['v' => 'ab']], schema(str_schema('v')))
                ->values(),
        );
    }

    public function test_every_array_row_gives_its_count(): void
    {
        static::assertSame(
            [1, 2],
            (new FunctionContext(flow_context()))
                ->column(
                    size(ref('v')),
                    [['v' => [1]], ['v' => [1, 2]]],
                    schema(list_schema('v', type_list(type_integer()))),
                )
                ->values(),
        );
    }

    public function test_size_expression_on_integer_value(): void
    {
        static::assertNull((new FunctionContext(flow_context()))->eval(size(lit(1)), [], schema()));
    }

    public function test_size_expression_on_string_value(): void
    {
        static::assertSame(3, (new FunctionContext(flow_context()))->eval(size(lit('foo')), [], schema()));
    }
}
