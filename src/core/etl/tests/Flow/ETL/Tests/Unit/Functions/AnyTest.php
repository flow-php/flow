<?php

declare(strict_types=1);

namespace Flow\ETL\Tests\Unit\Functions;

use Flow\ETL\Functions\Any;
use Flow\ETL\Functions\ReferenceResolver;
use Flow\ETL\Tests\Context\FunctionContext;
use Flow\ETL\Tests\Double\FailingOnValuesFunction;
use Flow\ETL\Tests\FlowTestCase;
use Generator;
use PHPUnit\Framework\Attributes\DataProvider;

use function array_is_list;
use function Flow\ETL\DSL\any;
use function Flow\ETL\DSL\array_to_rows;
use function Flow\ETL\DSL\bool_schema;
use function Flow\ETL\DSL\flow_context;
use function Flow\ETL\DSL\int_schema;
use function Flow\ETL\DSL\lit;
use function Flow\ETL\DSL\now;
use function Flow\ETL\DSL\ref;
use function Flow\ETL\DSL\schema;
use function Flow\ETL\DSL\str_schema;

final class AnyTest extends FlowTestCase
{
    /**
     * @return \Generator<string, array{?bool, ?bool, ?bool}>
     */
    public static function three_valued_or(): Generator
    {
        yield 'true or false' => [true, false, true];

        yield 'true or null' => [true, null, true];

        yield 'false or false' => [false, false, false];

        yield 'false or null' => [false, null, null];

        yield 'null or null' => [null, null, null];
    }

    /**
     * @param ?bool $left
     * @param ?bool $right
     * @param ?bool $expected
     */
    #[DataProvider('three_valued_or')]
    public function test_three_valued_truth_table(?bool $left, ?bool $right, ?bool $expected): void
    {
        static::assertSame($expected, (new FunctionContext(flow_context()))->eval(
            new Any(lit($left), lit($right)),
            [],
            schema(),
        ));
    }

    public function test_any_expression_on_boolean_false_value(): void
    {
        static::assertFalse((new FunctionContext(flow_context()))->eval(any(lit(false)), [], schema()));
    }

    public function test_any_expression_on_boolean_true_value(): void
    {
        static::assertTrue((new FunctionContext(flow_context()))->eval(any(lit(true)), [], schema()));
    }

    public function test_any_expression_on_is_null_expression(): void
    {
        static::assertTrue((new FunctionContext(flow_context()))->eval(
            any(ref('value')->isNull()),
            ['value' => null],
            schema(str_schema('value', nullable: true)),
        ));
    }

    public function test_any_expression_on_multiple_boolean_values(): void
    {
        static::assertTrue((new FunctionContext(flow_context()))->eval(
            any(lit(false), lit(true), lit(false)),
            [],
            schema(),
        ));
    }

    public function test_an_undecided_row_only_reaches_the_next_argument(): void
    {
        $rows = array_to_rows(
            [['c' => true, 'v' => 99], ['c' => false, 'v' => 1]],
            schema(bool_schema('c'), int_schema('v')),
        );

        static::assertSame(
            [true, true],
            (new ReferenceResolver())
                ->resolve(any(ref('c'), (new FailingOnValuesFunction(ref('v'), [99]))->isNotNull()), $rows->schema())
                ->eval($rows, flow_context()->backend())
                ->values(),
        );
    }

    public function test_a_non_boolean_conjunct_counts_by_its_truthiness(): void
    {
        static::assertSame(
            [false, true, false, null],
            (new FunctionContext(flow_context()))
                ->column(
                    any(ref('i')),
                    [['i' => 0], ['i' => 2], ['i' => 0], ['i' => null]],
                    schema(int_schema('i', nullable: true)),
                )
                ->values(),
        );
    }

    public function test_deterministic_needs_every_child_deterministic(): void
    {
        static::assertFalse(any(now(), lit(true))->deterministic());
        static::assertTrue(any(lit(true), lit(false))->deterministic());
    }

    public function test_resolved_needs_every_child_resolved(): void
    {
        static::assertFalse(any(ref('a'))->resolved());
        static::assertTrue(any(lit(true), lit(false))->resolved());
    }

    public function test_children_of_named_arguments_are_a_list(): void
    {
        static::assertTrue(array_is_list(any(first: lit(true), second: lit(false))->children()));
    }
}
