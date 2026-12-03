<?php

declare(strict_types=1);

namespace Flow\ETL\Tests\Unit\Functions;

use Flow\ETL\Foundation\Exception\EvaluationException;
use Flow\ETL\Foundation\Exception\InvalidArgumentException;
use Flow\ETL\Tests\Context\FunctionContext;
use Flow\ETL\Tests\FlowTestCase;

use function Flow\ETL\DSL\flow_context;
use function Flow\ETL\DSL\int_schema;
use function Flow\ETL\DSL\lit;
use function Flow\ETL\DSL\ref;
use function Flow\ETL\DSL\schema;
use function Flow\ETL\DSL\split;
use function Flow\ETL\DSL\str_schema;

final class SplitTest extends FlowTestCase
{
    public function test_split_not_string(): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessageIsOrContains('Expected type "string", got "integer".');

        new FunctionContext(flow_context())->eval(split(lit(123), ','), [], schema());
    }

    public function test_split_string(): void
    {
        static::assertSame(
            ['foo', 'bar', 'baz'],
            new FunctionContext(flow_context())->eval(split(lit('foo,bar,baz'), ','), [], schema()),
        );
    }

    public function test_split_string_with_limit(): void
    {
        static::assertSame(
            ['foo', 'bar,baz'],
            new FunctionContext(flow_context())->eval(split(lit('foo,bar,baz'), ',', 2), [], schema()),
        );
    }

    public function test_split_on_null(): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessageIsOrContains('Split function requires non-null value');

        new FunctionContext(flow_context())->eval(
            split(ref('value'), ','),
            ['value' => null],
            schema(str_schema('value', nullable: true)),
        );
    }

    public function test_a_null_separator_is_refused(): void
    {
        $this->expectException(EvaluationException::class);
        $this->expectExceptionMessageIsOrContains(
            'Split function requires non-null separator and limit, separator cannot be empty (row 0)',
        );

        new FunctionContext(flow_context())->eval(
            ref('value')->split(ref('separator')),
            ['value' => 'a,b', 'separator' => null],
            schema(str_schema('value'), str_schema('separator', nullable: true)),
        );
    }

    public function test_a_null_limit_is_refused(): void
    {
        $this->expectException(EvaluationException::class);
        $this->expectExceptionMessageIsOrContains(
            'Split function requires non-null separator and limit, separator cannot be empty (row 0)',
        );

        new FunctionContext(flow_context())->eval(
            ref('value')->split(',', ref('limit')),
            ['value' => 'a,b', 'limit' => null],
            schema(str_schema('value'), int_schema('limit', nullable: true)),
        );
    }
}
