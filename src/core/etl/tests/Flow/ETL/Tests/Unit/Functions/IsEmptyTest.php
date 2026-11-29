<?php

declare(strict_types=1);

namespace Flow\ETL\Tests\Unit\Functions;

use Flow\ETL\Functions\ReferenceResolver;
use Flow\ETL\Tests\Context\FunctionContext;
use Flow\ETL\Tests\FlowTestCase;

use function Flow\ETL\DSL\array_to_rows;
use function Flow\ETL\DSL\flow_context;
use function Flow\ETL\DSL\ref;
use function Flow\ETL\DSL\schema;
use function Flow\ETL\DSL\str_schema;

final class IsEmptyTest extends FlowTestCase
{
    public function test_a_null_row_does_not_stop_later_rows(): void
    {
        $rows = array_to_rows([['str' => null], ['str' => '']], schema(str_schema('str', nullable: true)));

        static::assertSame(
            [null, true],
            (new ReferenceResolver())
                ->resolve(ref('str')->isEmpty(), $rows->schema())
                ->eval($rows, flow_context()->backend())
                ->values(),
        );
    }

    public function test_is_empty_empty_string(): void
    {
        static::assertTrue((new FunctionContext(flow_context()))->eval(
            ref('str')->isEmpty(),
            ['str' => ''],
            schema(str_schema('str')),
        ));
    }

    public function test_is_empty_non_empty_string(): void
    {
        static::assertFalse((new FunctionContext(flow_context()))->eval(
            ref('str')->isEmpty(),
            ['str' => 'hello'],
            schema(str_schema('str')),
        ));
    }

    public function test_is_empty_returns_null_for_null_input(): void
    {
        static::assertNull((new FunctionContext(flow_context()))->eval(
            ref('str')->isEmpty(),
            ['str' => null],
            schema(str_schema('str', nullable: true)),
        ));
    }

    public function test_is_empty_single_character_string(): void
    {
        static::assertFalse((new FunctionContext(flow_context()))->eval(
            ref('str')->isEmpty(),
            ['str' => 'a'],
            schema(str_schema('str')),
        ));
    }
}
