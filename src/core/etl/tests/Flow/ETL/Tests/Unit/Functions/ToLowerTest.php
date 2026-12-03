<?php

declare(strict_types=1);

namespace Flow\ETL\Tests\Unit\Functions;

use Flow\ETL\Foundation\Exception\InvalidArgumentException;
use Flow\ETL\Tests\Context\FunctionContext;
use Flow\ETL\Tests\FlowTestCase;

use function Flow\ETL\DSL\flow_context;
use function Flow\ETL\DSL\lit;
use function Flow\ETL\DSL\lower;
use function Flow\ETL\DSL\ref;
use function Flow\ETL\DSL\schema;
use function Flow\ETL\DSL\str_schema;

final class ToLowerTest extends FlowTestCase
{
    public function test_string_to_lower(): void
    {
        static::assertSame('lower', new FunctionContext(flow_context())->eval(lower(lit('LOWER')), [], schema()));
    }

    public function test_lower_on_null(): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessageIsOrContains('ToLower function requires non-null value');

        new FunctionContext(flow_context())->eval(
            lower(ref('string')),
            ['string' => null],
            schema(str_schema('string', nullable: true)),
        );
    }
}
