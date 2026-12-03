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
use function Flow\ETL\DSL\regex_match_all;
use function Flow\ETL\DSL\schema;
use function Flow\ETL\DSL\str_schema;

final class RegexMatchAllTest extends FlowTestCase
{
    public function test_regex_match_all_expression_on_invalid_flags(): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessageIsOrContains('Expected type "integer", got "string".');

        new FunctionContext(flow_context())->eval(
            regex_match_all(lit('/\d+/'), lit('12 apples and 45 oranges'), lit('invalid')),
            [],
            schema(),
        );
    }

    public function test_regex_match_all_expression_on_invalid_pattern(): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessageIsOrContains('Expected type "string", got "integer".');

        new FunctionContext(flow_context())->eval(
            regex_match_all(lit(1), lit('12 apples and 45 oranges')),
            [],
            schema(),
        );
    }

    public function test_regex_match_all_expression_on_invalid_subject(): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessageIsOrContains('Expected type "string", got "integer".');

        new FunctionContext(flow_context())->eval(regex_match_all(lit('/\d+/'), lit(2)), [], schema());
    }

    public function test_any_null_argument_gives_null_and_the_next_row_still_matches(): void
    {
        static::assertSame(
            [null, null, null, null, true],
            new FunctionContext(flow_context())
                ->column(
                    regex_match_all(ref('pattern'), ref('subject'), ref('flags'), ref('offset')),
                    [
                        ['pattern' => null, 'subject' => 'a', 'flags' => 0, 'offset' => 0],
                        ['pattern' => '/a/', 'subject' => null, 'flags' => 0, 'offset' => 0],
                        ['pattern' => '/a/', 'subject' => 'a', 'flags' => null, 'offset' => 0],
                        ['pattern' => '/a/', 'subject' => 'a', 'flags' => 0, 'offset' => null],
                        ['pattern' => '/a/', 'subject' => 'a', 'flags' => 0, 'offset' => 0],
                    ],
                    schema(
                        str_schema('pattern', nullable: true),
                        str_schema('subject', nullable: true),
                        int_schema('flags', nullable: true),
                        int_schema('offset', nullable: true),
                    ),
                )
                ->values(),
        );
    }

    public function test_regex_match_all_expression_on_valid_strings(): void
    {
        static::assertTrue(new FunctionContext(flow_context())->eval(
            regex_match_all(lit('/\d+/'), lit('12 apples and 45 oranges')),
            [],
            schema(),
        ));
    }

    public function test_regex_match_all_expression_without_a_match_is_false(): void
    {
        static::assertFalse(new FunctionContext(flow_context())->eval(
            regex_match_all(lit('/\d+/'), lit('apples')),
            [],
            schema(),
        ));
    }

    public function test_regex_match_all_expression_on_valid_strings_with_flags(): void
    {
        static::assertTrue(new FunctionContext(flow_context())->eval(
            regex_match_all(
                lit('/(\d+(?:\.\d+)?)\s+([A-Z]{3})/'),
                lit('124.23 EUR 12 USD 45 PLN'),
                lit(PREG_PATTERN_ORDER),
            ),
            [],
            schema(),
        ));
    }
}
