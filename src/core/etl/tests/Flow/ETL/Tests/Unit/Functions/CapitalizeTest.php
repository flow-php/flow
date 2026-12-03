<?php

declare(strict_types=1);

namespace Flow\ETL\Tests\Unit\Functions;

use Flow\ETL\Foundation\Exception\InvalidArgumentException;
use Flow\ETL\Tests\Context\FunctionContext;
use Flow\ETL\Tests\FlowTestCase;

use function Flow\ETL\DSL\flow_context;
use function Flow\ETL\DSL\int_schema;
use function Flow\ETL\DSL\ref;
use function Flow\ETL\DSL\schema;
use function Flow\ETL\DSL\str_schema;

final class CapitalizeTest extends FlowTestCase
{
    public function test_capitalize_valid_string(): void
    {
        static::assertSame('This Is A Value', new FunctionContext(flow_context())->eval(
            ref('string')->capitalize(),
            ['string' => 'this is a value'],
            schema(str_schema('string')),
        ));
    }

    public function test_capitalize_multibyte_words(): void
    {
        static::assertSame('Żółw Ćma', new FunctionContext(flow_context())->eval(
            ref('string')->capitalize(),
            ['string' => 'żółw ćma'],
            schema(str_schema('string')),
        ));
    }

    public function test_capitalize_an_integer(): void
    {
        static::assertSame('12', new FunctionContext(flow_context())->eval(
            ref('number')->capitalize(),
            ['number' => 12],
            schema(int_schema('number')),
        ));
    }

    public function test_capitalize_on_null(): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessageIsOrContains('Capitalize function requires non-null value');

        new FunctionContext(flow_context())->eval(
            ref('string')->capitalize(),
            ['string' => null],
            schema(str_schema('string', nullable: true)),
        );
    }
}
