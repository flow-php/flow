<?php

declare(strict_types=1);

namespace Flow\ETL\Tests\Unit\Functions;

use Flow\ETL\Foundation\Exception\InvalidArgumentException;
use Flow\ETL\Functions\RegexAll;
use Flow\ETL\Tests\Context\DescribeRoundTrip;
use Flow\ETL\Tests\Context\FunctionContext;
use Flow\ETL\Tests\Context\ScalarFunctionFixtures;
use Flow\ETL\Tests\FlowTestCase;
use Flow\ETL\Values\Column\PhpBackend;
use PHPUnit\Framework\Attributes\TestWith;

use function Flow\ETL\DSL\flow_context;
use function Flow\ETL\DSL\lit;
use function Flow\ETL\DSL\ref;
use function Flow\ETL\DSL\regex_all;
use function Flow\ETL\DSL\schema;
use function Flow\ETL\DSL\str_schema;

final class RegexAllTest extends FlowTestCase
{
    public function test_regex_all_expression_on_invalid_subject(): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessageIsOrContains('Expected type "string", got "integer".');

        new FunctionContext(flow_context())->eval(regex_all(lit('/\d+/'), lit(2)), [], schema());
    }

    public function test_regex_all_expression_on_no_match(): void
    {
        static::assertNull(new FunctionContext(flow_context())->eval(
            regex_all(lit('/\d+/'), lit('apples and oranges')),
            [],
            schema(),
        ));
    }

    public function test_regex_all_expression_on_valid_strings(): void
    {
        static::assertEquals(
            [
                ['124.23 EUR', '12 USD', '45 PLN'],
                ['124.23',     '12',     '45'],
                ['EUR',        'USD',    'PLN'],
            ],
            new FunctionContext(flow_context())->eval(
                regex_all(lit('/(\d+(?:\.\d+)?)\s+([A-Z]{3})/'), lit('124.23 EUR 12 USD 45 PLN')),
                [],
                schema(),
            ),
        );
    }

    #[TestWith([PREG_OFFSET_CAPTURE])]
    #[TestWith([PREG_UNMATCHED_AS_NULL])]
    #[TestWith([PREG_SET_ORDER])]
    public function test_a_flag_that_changes_the_result_shape_is_refused(int $flag): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessageIsOrContains(
            'RegexAll does not support PREG_OFFSET_CAPTURE, PREG_UNMATCHED_AS_NULL or PREG_SET_ORDER flags',
        );

        regex_all(lit('/a/'), lit('a'), $flag);
    }

    public function test_the_default_offset_starts_at_the_beginning(): void
    {
        static::assertSame(
            [['a']],
            new FunctionContext(flow_context())->eval(regex_all(lit('/a/'), lit('ab')), [], schema()),
        );
    }

    public function test_a_null_subject_is_refused(): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessageIsOrContains('RegexAll requires non-null subject');

        new FunctionContext(flow_context())->eval(
            regex_all(lit('/a/'), ref('subject')),
            ['subject' => null],
            schema(str_schema('subject', nullable: true)),
        );
    }

    public function test_every_matching_row_gives_its_matches(): void
    {
        static::assertSame(
            [[['a']], [['a', 'a']]],
            new FunctionContext(flow_context())
                ->column(
                    regex_all(lit('/a/'), ref('subject')),
                    [['subject' => 'a'], ['subject' => 'aa']],
                    schema(str_schema('subject')),
                )
                ->values(),
        );
    }

    public function test_regex_expression_on_invalid_pattern(): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessageIsOrContains('Expected type "string", got "integer".');

        new FunctionContext(flow_context())->eval(regex_all(lit(1), lit('12 apples and 45 oranges')), [], schema());
    }

    public function test_describe_round_trips(): void
    {
        $context = new FunctionContext();
        $function = new RegexAll(lit('/a/'), ref('string'), 0, 1);
        $rebuilt = DescribeRoundTrip::rebuilt($function);
        $rows = ScalarFunctionFixtures::rows(new PhpBackend());
        $schema = ScalarFunctionFixtures::schema();

        static::assertSame($context->exported($function, $rows, $schema), $context->exported($rebuilt, $rows, $schema));
    }
}
