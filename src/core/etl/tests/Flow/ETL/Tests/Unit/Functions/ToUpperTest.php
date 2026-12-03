<?php

declare(strict_types=1);

namespace Flow\ETL\Tests\Unit\Functions;

use Flow\ETL\Foundation\Exception\InvalidArgumentException;
use Flow\ETL\Tests\Context\FunctionContext;
use Flow\ETL\Tests\FlowTestCase;

use function Flow\ETL\DSL\flow_context;
use function Flow\ETL\DSL\lit;
use function Flow\ETL\DSL\ref;
use function Flow\ETL\DSL\schema;
use function Flow\ETL\DSL\str_schema;
use function Flow\ETL\DSL\upper;

final class ToUpperTest extends FlowTestCase
{
    public function test_string_to_upper(): void
    {
        static::assertSame('UPPER', new FunctionContext(flow_context())->eval(upper(lit('upper')), [], schema()));
    }

    public function test_upper_on_null(): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessageIsOrContains('ToUpper function requires non-null value');

        new FunctionContext(flow_context())->eval(
            upper(ref('string')),
            ['string' => null],
            schema(str_schema('string', nullable: true)),
        );
    }

    public function test_multibyte_letters_are_upper_cased(): void
    {
        static::assertSame('ŻÓŁW', new FunctionContext(flow_context())->eval(upper(lit('żółw')), [], schema()));
    }
}
