<?php

declare(strict_types=1);

namespace Flow\ETL\Tests\Unit\Functions\Join\Condition;

use Flow\ETL\Foundation\Describe\Rebuild;
use Flow\ETL\Foundation\Exception\InvalidArgumentException;
use Flow\ETL\Functions\Join\Condition\All;
use Flow\ETL\Functions\Join\Condition\Equal;
use Flow\ETL\Tests\Context\DescribeRoundTrip;
use Flow\ETL\Tests\Double\ConstantComparison;
use Flow\ETL\Tests\FlowTestCase;

use function array_is_list;
use function Flow\ETL\DSL\array_to_rows;
use function Flow\ETL\DSL\int_schema;
use function Flow\ETL\DSL\ref;
use function Flow\ETL\DSL\schema;
use function Flow\ETL\DSL\str_schema;
use function Flow\Types\DSL\type_array;

final class AllTest extends FlowTestCase
{
    public function test_from_description_without_comparisons_is_refused(): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessageIsOrContains(All::class . ' holds at least one comparison');

        All::fromDescription(['comparisons' => []], new Rebuild());
    }

    public function test_from_description_takes_string_keyed_comparisons(): void
    {
        $described = new Equal('a', 'b')->describe();

        static::assertNotNull($described);
        static::assertEquals(
            [ref('a')],
            All::fromDescription(['comparisons' => ['x' => $described->normalize()]], new Rebuild())->left(),
        );
    }

    public function test_describe_lists_comparisons_given_by_name(): void
    {
        $described = new All(new Equal('a', 'b'), x: new Equal('c', 'd'))->describe();

        static::assertNotNull($described);
        static::assertTrue(array_is_list(type_array()->assert(
            type_array()->assert($described->normalize()['data'])['comparisons'] ?? null,
        )));
    }

    public function test_left_lists_a_shared_column_once(): void
    {
        static::assertEquals([ref('a')], new All(new Equal('a', 'b'), new Equal('a', 'c'))->left());
    }

    public function test_right_lists_a_shared_column_once(): void
    {
        static::assertEquals([ref('b')], new All(new Equal('a', 'b'), new Equal('c', 'b'))->right());
    }

    public function test_describe_round_trips(): void
    {
        $comparison = new All(new Equal('a', 'a'), new Equal('b', 'b'));
        $left = array_to_rows(
            [['a' => 1, 'b' => 'x'], ['a' => 2, 'b' => 'y'], ['a' => 3, 'b' => 'z']],
            schema(int_schema('a'), str_schema('b')),
        );
        $right = array_to_rows(
            [['a' => 1, 'b' => 'x'], ['a' => 9, 'b' => 'y'], ['a' => 3, 'b' => 'q']],
            schema(int_schema('a'), str_schema('b')),
        );

        static::assertSame(
            $comparison->compare($left, $right),
            DescribeRoundTrip::rebuilt($comparison)->compare($left, $right),
        );
    }

    public function test_failure(): void
    {
        static::assertSame(
            [false],
            new All(new ConstantComparison(true), new ConstantComparison(false))->compare(
                array_to_rows([['id' => 1]], schema(int_schema('id'))),
                array_to_rows([['id' => 2]], schema(int_schema('id'))),
            ),
        );
    }

    public function test_failure_of_an_earlier_comparison_holds_when_a_later_one_matches(): void
    {
        static::assertSame(
            [false],
            new All(new ConstantComparison(false), new ConstantComparison(true))->compare(
                array_to_rows([['id' => 1]], schema(int_schema('id'))),
                array_to_rows([['id' => 2]], schema(int_schema('id'))),
            ),
        );
    }

    public function test_success(): void
    {
        static::assertSame(
            [true],
            new All(new ConstantComparison(true), new ConstantComparison(true))->compare(
                array_to_rows([['id' => 1]], schema(int_schema('id'))),
                array_to_rows([['id' => 2]], schema(int_schema('id'))),
            ),
        );
    }

    public function test_combines_children_element_wise(): void
    {
        static::assertSame(
            [true, false, false],
            new All(new Equal('a', 'a'), new Equal('b', 'b'))->compare(
                array_to_rows(
                    [['a' => 1, 'b' => 1], ['a' => 1, 'b' => 2], ['a' => 3, 'b' => 3]],
                    schema(int_schema('a'), int_schema('b')),
                ),
                array_to_rows(
                    [['a' => 1, 'b' => 1], ['a' => 1, 'b' => 9], ['a' => 9, 'b' => 9]],
                    schema(int_schema('a'), int_schema('b')),
                ),
            ),
        );
    }
}
