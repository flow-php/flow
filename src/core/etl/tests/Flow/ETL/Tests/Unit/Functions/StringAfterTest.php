<?php

declare(strict_types=1);

namespace Flow\ETL\Tests\Unit\Functions;

use Flow\ETL\Foundation\Exception\InvalidArgumentException;
use Flow\ETL\Tests\Context\FunctionContext;
use Flow\ETL\Tests\FlowTestCase;

use function Flow\ETL\DSL\bool_schema;
use function Flow\ETL\DSL\flow_context;
use function Flow\ETL\DSL\ref;
use function Flow\ETL\DSL\schema;
use function Flow\ETL\DSL\str_schema;

final class StringAfterTest extends FlowTestCase
{
    public function test_string_after(): void
    {
        static::assertSame(' world', new FunctionContext(flow_context())->eval(
            ref('str')->stringAfter(ref('needle')),
            ['str' => 'hello world', 'needle' => 'hello'],
            schema(str_schema('str'), str_schema('needle')),
        ));

        static::assertSame(' world', new FunctionContext(flow_context())->eval(
            ref('str')->stringAfter(ref('needle')),
            ['str' => 'hello world', 'needle' => 'o'],
            schema(str_schema('str'), str_schema('needle')),
        ));
    }

    public function test_the_needle_is_excluded_by_default(): void
    {
        static::assertSame('b', new FunctionContext(flow_context())->eval(
            ref('str')->stringAfter('.'),
            ['str' => 'a.b'],
            schema(str_schema('str')),
        ));
    }

    public function test_a_null_include_needle_excludes_the_needle(): void
    {
        static::assertSame('b', new FunctionContext(flow_context())->eval(
            ref('str')->stringAfter('.', ref('include')),
            ['str' => 'a.b', 'include' => null],
            schema(str_schema('str'), bool_schema('include', nullable: true)),
        ));
    }

    public function test_string_after_including_needle(): void
    {
        static::assertSame('o world', new FunctionContext(flow_context())->eval(
            ref('str')->stringAfter(ref('needle'), includeNeedle: true),
            ['str' => 'hello world', 'needle' => 'o'],
            schema(str_schema('str'), str_schema('needle')),
        ));
    }

    public function test_string_after_throws_on_null_input(): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessageIsOrContains('StringAfter function requires non-null value');

        new FunctionContext(flow_context())->eval(
            ref('str')->stringAfter('x'),
            ['str' => null],
            schema(str_schema('str', nullable: true)),
        );
    }
}
