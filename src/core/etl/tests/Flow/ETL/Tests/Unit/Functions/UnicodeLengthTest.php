<?php

declare(strict_types=1);

namespace Flow\ETL\Tests\Unit\Functions;

use Flow\ETL\Foundation\Exception\InvalidArgumentException;
use Flow\ETL\Tests\Context\FunctionContext;
use Flow\ETL\Tests\FlowTestCase;

use function Flow\ETL\DSL\flow_context;
use function Flow\ETL\DSL\ref;
use function Flow\ETL\DSL\schema;
use function Flow\ETL\DSL\str_schema;

final class UnicodeLengthTest extends FlowTestCase
{
    public function test_unicode_length_ascii_string(): void
    {
        static::assertSame(5, new FunctionContext(flow_context())->eval(
            ref('str')->unicodeLength(),
            ['str' => 'hello'],
            schema(str_schema('str')),
        ));
    }

    public function test_unicode_length_empty_string(): void
    {
        static::assertSame(0, new FunctionContext(flow_context())->eval(
            ref('str')->unicodeLength(),
            ['str' => ''],
            schema(str_schema('str')),
        ));
    }

    public function test_unicode_length_throws_on_null_input(): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessageIsOrContains('UnicodeLength function requires non-null value');

        new FunctionContext(flow_context())->eval(
            ref('str')->unicodeLength(),
            ['str' => null],
            schema(str_schema('str', nullable: true)),
        );
    }
}
