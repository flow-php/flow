<?php

declare(strict_types=1);

namespace Flow\ETL\Tests\Unit\Functions;

use Flow\ETL\Foundation\Exception\InvalidArgumentException;
use Flow\ETL\Tests\Context\FunctionContext;
use Flow\ETL\Tests\FlowTestCase;

use function Flow\ETL\DSL\flow_context;
use function Flow\ETL\DSL\int_schema;
use function Flow\ETL\DSL\lit;
use function Flow\ETL\DSL\ref;
use function Flow\ETL\DSL\sanitize;
use function Flow\ETL\DSL\schema;
use function Flow\ETL\DSL\str_schema;

final class SanitizeTest extends FlowTestCase
{
    public function test_sanitize_on_non_string_value(): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessageIsOrContains('Expected type "string", got "integer".');

        new FunctionContext(flow_context())->eval(
            ref('value')->sanitize(),
            ['value' => 1000],
            schema(int_schema('value')),
        );
    }

    public function test_sanitize_on_valid_string(): void
    {
        static::assertSame('****', new FunctionContext(flow_context())->eval(
            ref('value')->sanitize(),
            ['value' => 'test'],
            schema(str_schema('value')),
        ));
    }

    public function test_sanitize_on_valid_string_with_left_characters(): void
    {
        static::assertSame('te**', new FunctionContext(flow_context())->eval(
            ref('value')->sanitize(skipCharacters: lit(2)),
            ['value' => 'test'],
            schema(str_schema('value')),
        ));
    }

    public function test_sanitize_on_valid_string_with_left_characters_longer_than_string(): void
    {
        static::assertSame('****', new FunctionContext(flow_context())->eval(
            ref('value')->sanitize(skipCharacters: lit(5)),
            ['value' => 'test'],
            schema(str_schema('value')),
        ));
    }

    public function test_sanitize_on_valid_string_with_placeholder(): void
    {
        static::assertSame('----', new FunctionContext(flow_context())->eval(
            ref('value')->sanitize(lit('-')),
            ['value' => 'test'],
            schema(str_schema('value')),
        ));
    }

    public function test_sanitize_on_null(): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessageIsOrContains('Sanitize function requires non-null value');

        new FunctionContext(flow_context())->eval(
            ref('value')->sanitize(),
            ['value' => null],
            schema(str_schema('value', nullable: true)),
        );
    }

    public function test_skipped_characters_count_multibyte_characters_and_each_row_is_sanitized(): void
    {
        static::assertSame(
            ['ż***', 'a*', '*'],
            new FunctionContext(flow_context())
                ->column(
                    sanitize(ref('value'), lit('*'), lit(1)),
                    [['value' => 'żółw'], ['value' => 'ab'], ['value' => 'b']],
                    schema(str_schema('value')),
                )
                ->values(),
        );
    }

    public function test_a_value_as_long_as_the_skipped_characters_is_fully_masked(): void
    {
        static::assertSame('**', new FunctionContext(flow_context())->eval(
            sanitize(lit('ab'), lit('*'), lit(2)),
            [],
            schema(),
        ));
    }
}
