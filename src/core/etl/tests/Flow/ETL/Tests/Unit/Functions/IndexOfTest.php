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

final class IndexOfTest extends FlowTestCase
{
    public function test_index_of_ignoring_case_over_two_rows(): void
    {
        $rows = array_to_rows([['str' => 'Abc'], ['str' => 'xA']], schema(str_schema('str')));

        static::assertSame(
            [0, 1],
            new ReferenceResolver()
                ->resolve(ref('str')->indexOf('a', ignoreCase: true), $rows->schema())
                ->eval($rows, flow_context()->backend())
                ->values(),
        );
    }

    public function test_index_of(): void
    {
        static::assertSame(5, new FunctionContext(flow_context())->eval(
            ref('str')->indexOf('x', offset: 5),
            ['str' => 'AbBAsxa'],
            schema(str_schema('str')),
        ));

        static::assertSame(0, new FunctionContext(flow_context())->eval(
            ref('str')->indexOf('A', ignoreCase: true),
            ['str' => 'abbbbb'],
            schema(str_schema('str')),
        ));

        static::assertSame(5, new FunctionContext(flow_context())->eval(
            ref('str')->indexOf('x', offset: 5),
            ['str' => 'AbBAsxa'],
            schema(str_schema('str')),
        ));

        static::assertNull(new FunctionContext(flow_context())->eval(
            ref('str')->indexOf('x', offset: 2),
            ['str' => 'Abba'],
            schema(str_schema('str')),
        ));
    }

    public function test_index_of_with_null_ignore_case_is_case_sensitive(): void
    {
        static::assertNull(new FunctionContext(flow_context())->eval(
            ref('str')->indexOf('a', ref('ignore_case')),
            ['str' => 'Abc', 'ignore_case' => null],
            schema(str_schema('str'), bool_schema('ignore_case', nullable: true)),
        ));
    }

    public function test_index_of_is_case_sensitive_by_default(): void
    {
        static::assertNull(new FunctionContext(flow_context())->eval(
            ref('s')->indexOf('a'),
            ['s' => 'Abc'],
            schema(str_schema('s')),
        ));
    }

    public function test_index_of_throws_on_null_needle(): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessageIsOrContains('IndexOf function requires non-null string and needle');

        new FunctionContext(flow_context())->eval(
            ref('str')->indexOf(ref('needle')),
            ['str' => 'x', 'needle' => null],
            schema(str_schema('str'), str_schema('needle', nullable: true)),
        );
    }

    public function test_index_of_throws_on_null_string(): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessageIsOrContains('IndexOf function requires non-null string and needle');

        new FunctionContext(flow_context())->eval(
            ref('str')->indexOf('x'),
            ['str' => null],
            schema(str_schema('str', nullable: true)),
        );
    }
}
