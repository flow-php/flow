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
use function Flow\ETL\DSL\regex_match;
use function Flow\ETL\DSL\schema;
use function Flow\ETL\DSL\str_schema;

final class RegexMatchTest extends FlowTestCase
{
    public function test_regex_match_expression_on_invalid_pattern(): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessageIsOrContains('Expected type "string", got "integer".');

        new FunctionContext(flow_context())->eval(regex_match(lit(1), lit('12 apples and 45 oranges')), [], schema());
    }

    public function test_regex_match_expression_on_invalid_subject(): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessageIsOrContains('Expected type "string", got "integer".');

        new FunctionContext(flow_context())->eval(regex_match(lit('/\d+/'), lit(2)), [], schema());
    }

    public function test_regex_match_expression_on_no_match(): void
    {
        static::assertFalse(new FunctionContext(flow_context())->eval(
            regex_match(lit('/\d+/'), lit('apples and oranges')),
            [],
            schema(),
        ));
    }

    public function test_the_default_offset_starts_at_the_beginning(): void
    {
        static::assertTrue(new FunctionContext(flow_context())->eval(
            regex_match(lit('/^a/'), lit('ab')),
            [],
            schema(),
        ));
    }

    public function test_any_null_argument_gives_null_and_the_next_row_still_matches(): void
    {
        static::assertSame(
            [null, null, null, null, true],
            new FunctionContext(flow_context())
                ->column(
                    regex_match(ref('pattern'), ref('subject'), ref('flags'), ref('offset')),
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

    public function test_regex_match_expression_on_valid_strings(): void
    {
        static::assertTrue(new FunctionContext(flow_context())->eval(
            regex_match(lit('/\d+/'), lit('12 apples and 45 oranges')),
            [],
            schema(),
        ));
    }
}
