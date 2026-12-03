<?php

declare(strict_types=1);

namespace Flow\ETL\Tests\Unit\Functions;

use Flow\ETL\Foundation\Exception\EvaluationException;
use Flow\ETL\Foundation\Exception\InvalidArgumentException;
use Flow\ETL\Tests\Context\FunctionContext;
use Flow\ETL\Tests\FlowTestCase;

use function Flow\ETL\DSL\flow_context;
use function Flow\ETL\DSL\ref;
use function Flow\ETL\DSL\schema;
use function Flow\ETL\DSL\str_schema;

final class StrReplaceTest extends FlowTestCase
{
    public function test_str_replace_on_valid_string(): void
    {
        static::assertSame('1', new FunctionContext(flow_context())->eval(
            ref('value')->strReplace('test', '1'),
            ['value' => 'test'],
            schema(str_schema('value')),
        ));
    }

    public function test_str_replace_on_valid_string_with_array_of_replacements(): void
    {
        static::assertSame('test was successful', new FunctionContext(flow_context())->eval(
            ref('value')->strReplace(['is', 'broken'], ['was', 'successful']),
            ['value' => 'test is broken'],
            schema(str_schema('value')),
        ));
    }

    public function test_str_replace_on_null(): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessageIsOrContains('StrReplace function requires non-null value');

        new FunctionContext(flow_context())->eval(
            ref('value')->strReplace('test', '1'),
            ['value' => null],
            schema(str_schema('value', nullable: true)),
        );
    }

    public function test_a_null_search_is_refused(): void
    {
        $this->expectException(EvaluationException::class);
        $this->expectExceptionMessageIsOrContains('StrReplace function requires non-null search and replace (row 0)');

        new FunctionContext(flow_context())->eval(
            ref('value')->strReplace(ref('search'), 'x'),
            ['value' => 'abc', 'search' => null],
            schema(str_schema('value'), str_schema('search', nullable: true)),
        );
    }
}
