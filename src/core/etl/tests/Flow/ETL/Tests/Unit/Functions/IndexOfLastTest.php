<?php

declare(strict_types=1);

namespace Flow\ETL\Tests\Unit\Functions;

use Flow\ETL\Foundation\Exception\InvalidArgumentException;
use Flow\ETL\Functions\ReferenceResolver;
use Flow\ETL\Tests\Context\FunctionContext;
use Flow\ETL\Tests\FlowTestCase;

use function Flow\ETL\DSL\array_to_rows;
use function Flow\ETL\DSL\bool_schema;
use function Flow\ETL\DSL\flow_context;
use function Flow\ETL\DSL\ref;
use function Flow\ETL\DSL\schema;
use function Flow\ETL\DSL\str_schema;

final class IndexOfLastTest extends FlowTestCase
{
    public function test_index_of_last_ignoring_case_over_two_rows(): void
    {
        $rows = array_to_rows([['str' => 'Aa'], ['str' => 'aB']], schema(str_schema('str')));

        static::assertSame(
            [1, 0],
            new ReferenceResolver()
                ->resolve(ref('str')->indexOfLast('A', ignoreCase: true), $rows->schema())
                ->eval($rows, flow_context()->backend())
                ->values(),
        );
    }

    public function test_index_of_last_with_null_ignore_case_is_case_sensitive(): void
    {
        static::assertSame(0, new FunctionContext(flow_context())->eval(
            ref('str')->indexOfLast('A', ref('ignore_case')),
            ['str' => 'Aa', 'ignore_case' => null],
            schema(str_schema('str'), bool_schema('ignore_case', nullable: true)),
        ));
    }

    public function test_index_of_last_basic(): void
    {
        static::assertSame(9, new FunctionContext(flow_context())->eval(
            ref('str')->indexOfLast('l'),
            ['str' => 'hello world'],
            schema(str_schema('str')),
        ));
    }

    public function test_index_of_last_is_case_sensitive_by_default(): void
    {
        static::assertSame(0, new FunctionContext(flow_context())->eval(
            ref('s')->indexOfLast('A'),
            ['s' => 'Aa'],
            schema(str_schema('s')),
        ));
    }

    public function test_index_of_last_searches_from_the_start_by_default(): void
    {
        static::assertSame(0, new FunctionContext(flow_context())->eval(
            ref('s')->indexOfLast('a'),
            ['s' => 'ab'],
            schema(str_schema('s')),
        ));
    }

    public function test_index_of_last_not_found(): void
    {
        static::assertNull(new FunctionContext(flow_context())->eval(
            ref('str')->indexOfLast('x'),
            ['str' => 'hello world'],
            schema(str_schema('str')),
        ));
    }

    public function test_index_of_last_throws_on_null_needle(): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessageIsOrContains('IndexOfLast function requires non-null string and needle');

        new FunctionContext(flow_context())->eval(
            ref('str')->indexOfLast(ref('needle')),
            ['str' => 'hello', 'needle' => null],
            schema(str_schema('str'), str_schema('needle', nullable: true)),
        );
    }

    public function test_index_of_last_throws_on_null_string(): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessageIsOrContains('IndexOfLast function requires non-null string and needle');

        new FunctionContext(flow_context())->eval(
            ref('str')->indexOfLast('l'),
            ['str' => null],
            schema(str_schema('str', nullable: true)),
        );
    }

    public function test_index_of_last_with_scalar_function_parameters(): void
    {
        static::assertSame(9, new FunctionContext(flow_context())->eval(
            ref('str')->indexOfLast(ref('needle'), ref('ignore_case')),
            ['str' => 'hello world', 'needle' => 'L', 'ignore_case' => true],
            schema(str_schema('str'), str_schema('needle'), bool_schema('ignore_case')),
        ));
    }
}
