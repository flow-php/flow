<?php

declare(strict_types=1);

namespace Flow\ETL\Tests\Unit\Operators\Transformer;

use Flow\ETL\Foundation\Exception\InvalidArgumentException;
use Flow\ETL\Foundation\Exception\SchemaDefinitionNotFoundException;
use Flow\ETL\Functions\ScalarFunction;
use Flow\ETL\Operators\Transformer\ScalarFunctionFilterTransformer;
use Flow\ETL\Tests\Context\DescribeRoundTrip;
use Flow\ETL\Tests\Context\StepRoundTrip;
use Flow\ETL\Tests\FlowTestCase;
use Flow\ETL\Tests\Mother\ListColumnsMother;
use Flow\ETL\Tests\Mother\NullableColumnsMother;
use Generator;
use PHPUnit\Framework\Attributes\DataProvider;

use function Flow\ETL\DSL\array_to_rows;
use function Flow\ETL\DSL\config;
use function Flow\ETL\DSL\flow_context;
use function Flow\ETL\DSL\int_schema;
use function Flow\ETL\DSL\lit;
use function Flow\ETL\DSL\not;
use function Flow\ETL\DSL\ref;
use function Flow\ETL\DSL\rows;
use function Flow\ETL\DSL\schema;
use function Flow\ETL\DSL\str_schema;

final class ScalarFunctionFilterTransformerTest extends FlowTestCase
{
    /**
     * @return Generator<string, array{ScalarFunction}>
     */
    public static function comparisons(): Generator
    {
        yield '==' => [ref('a')->equals(ref('b'))];
        yield '!=' => [ref('a')->notEquals(ref('b'))];
        yield '>' => [ref('a')->greaterThan(ref('b'))];
        yield '>=' => [ref('a')->greaterThanEqual(ref('b'))];
        yield '<' => [ref('a')->lessThan(ref('b'))];
        yield '<=' => [ref('a')->lessThanEqual(ref('b'))];
    }

    public function test_bind_refuses_a_non_boolean_predicate(): void
    {
        $this->expectException(InvalidArgumentException::class);

        new ScalarFunctionFilterTransformer(ref('a'))->bind(schema(int_schema('a')));
    }

    public function test_bind_refuses_a_predicate_referencing_a_column_missing_from_the_input(): void
    {
        $this->expectException(SchemaDefinitionNotFoundException::class);

        new ScalarFunctionFilterTransformer(ref('missing')->equals(lit(1)))->bind(schema(int_schema('a')));
    }

    public function test_bind_returns_the_input_schema(): void
    {
        $input = schema(int_schema('a'), int_schema('b'));

        static::assertEquals(
            $input,
            new ScalarFunctionFilterTransformer(ref('a')->equals(ref('b')))->bind($input)->output,
        );
    }

    public function test_bind_narrows_is_not_null_reference(): void
    {
        static::assertEquals(
            NullableColumnsMother::onlyBNullable(),
            new ScalarFunctionFilterTransformer(ref('a')->isNotNull())->bind(
                NullableColumnsMother::bothNullable(),
            )->output,
        );
    }

    public function test_bind_narrows_not_is_null_reference(): void
    {
        static::assertEquals(
            NullableColumnsMother::onlyBNullable(),
            new ScalarFunctionFilterTransformer(not(ref('a')->isNull()))->bind(
                NullableColumnsMother::bothNullable(),
            )->output,
        );
    }

    #[DataProvider('comparisons')]
    public function test_bind_narrows_both_sides_of_a_comparison(ScalarFunction $predicate): void
    {
        static::assertEquals(
            NullableColumnsMother::noneNullable(),
            new ScalarFunctionFilterTransformer($predicate)->bind(NullableColumnsMother::bothNullable())->output,
        );
    }

    public function test_bind_narrows_the_needle_of_is_in(): void
    {
        static::assertEquals(
            NullableColumnsMother::onlyBNullable(),
            new ScalarFunctionFilterTransformer(ref('a')->isIn([1, 2]))->bind(
                NullableColumnsMother::bothNullable(),
            )->output,
        );
    }

    public function test_bind_narrows_not_same_against_a_null_literal(): void
    {
        static::assertEquals(
            NullableColumnsMother::onlyBNullable(),
            new ScalarFunctionFilterTransformer(ref('a')->notSame(lit(null)))->bind(
                NullableColumnsMother::bothNullable(),
            )->output,
        );
    }

    public function test_bind_narrows_same_against_a_non_null_literal(): void
    {
        static::assertEquals(
            NullableColumnsMother::onlyBNullable(),
            new ScalarFunctionFilterTransformer(ref('a')->same(lit(5)))->bind(
                NullableColumnsMother::bothNullable(),
            )->output,
        );
    }

    public function test_bind_narrows_every_conjunct_of_all(): void
    {
        static::assertEquals(
            NullableColumnsMother::noneNullable(),
            new ScalarFunctionFilterTransformer(ref('a')->isNotNull()->and(ref('b')->isNotNull()))->bind(
                NullableColumnsMother::bothNullable(),
            )->output,
        );
    }

    public function test_bind_narrows_the_value_of_between(): void
    {
        static::assertEquals(
            NullableColumnsMother::onlyBNullable(),
            new ScalarFunctionFilterTransformer(ref('a')->between(lit(1), lit(5)))->bind(
                NullableColumnsMother::bothNullable(),
            )->output,
        );
    }

    public function test_bind_keeps_nullable_for_any(): void
    {
        static::assertEquals(
            NullableColumnsMother::bothNullable(),
            new ScalarFunctionFilterTransformer(ref('a')->isNotNull()->or(ref('b')->isNotNull()))->bind(
                NullableColumnsMother::bothNullable(),
            )->output,
        );
    }

    public function test_bind_keeps_nullable_for_a_wrapped_reference(): void
    {
        static::assertEquals(
            NullableColumnsMother::bothNullable(),
            new ScalarFunctionFilterTransformer(ref('a')->plus(lit(1))->isNotNull())->bind(
                NullableColumnsMother::bothNullable(),
            )->output,
        );
    }

    public function test_bind_keeps_nullable_for_same_against_null_literal(): void
    {
        static::assertEquals(
            NullableColumnsMother::bothNullable(),
            new ScalarFunctionFilterTransformer(ref('a')->same(lit(null)))->bind(
                NullableColumnsMother::bothNullable(),
            )->output,
        );
    }

    public function test_bind_keeps_nullable_for_not_same_against_non_null_literal(): void
    {
        static::assertEquals(
            NullableColumnsMother::bothNullable(),
            new ScalarFunctionFilterTransformer(ref('a')->notSame(lit(5)))->bind(
                NullableColumnsMother::bothNullable(),
            )->output,
        );
    }

    public function test_bind_keeps_nullable_for_is_null(): void
    {
        static::assertEquals(
            NullableColumnsMother::bothNullable(),
            new ScalarFunctionFilterTransformer(ref('a')->isNull())->bind(
                NullableColumnsMother::bothNullable(),
            )->output,
        );
    }

    public function test_transform_returns_rows_with_the_bound_output_schema(): void
    {
        $bound = new ScalarFunctionFilterTransformer(ref('a')->isNotNull())->bind(
            NullableColumnsMother::bothNullable(),
        );

        static::assertEquals(NullableColumnsMother::onlyBNullable(), $bound->output);
        static::assertEquals(
            NullableColumnsMother::onlyBNullable(),
            $bound
                ->step
                ->transform(array_to_rows([
                    ['a' => 1, 'b' => 1],
                    ['a' => null, 'b' => 2],
                    ['a' => 3, 'b' => null],
                ], NullableColumnsMother::bothNullable()), flow_context(config())->backend())
                ->schema(),
        );
    }

    public function test_transform_narrows_a_batch_where_every_row_is_kept(): void
    {
        static::assertEquals(
            NullableColumnsMother::onlyBNullable(),
            new ScalarFunctionFilterTransformer(ref('a')->isNotNull())
                ->bind(NullableColumnsMother::bothNullable())
                ->step
                ->transform(array_to_rows([
                    ['a' => 1, 'b' => 1],
                    ['a' => 2, 'b' => null],
                ], NullableColumnsMother::bothNullable()), flow_context(config())->backend())
                ->schema(),
        );
    }

    public function test_transform_narrows_an_empty_batch(): void
    {
        static::assertEquals(
            NullableColumnsMother::onlyBNullable(),
            new ScalarFunctionFilterTransformer(ref('a')->isNotNull())
                ->bind(NullableColumnsMother::bothNullable())
                ->step
                ->transform(rows(NullableColumnsMother::bothNullable()), flow_context(config())->backend())
                ->schema(),
        );
    }

    public function test_equal(): void
    {
        static::assertSame(
            [
                ['a' => 1, 'b' => 1],
            ],
            new ScalarFunctionFilterTransformer(ref('a')->equals(ref('b')))
                ->transform(
                    array_to_rows(
                        [['a' => 1, 'b' => 1], ['a' => 1, 'b' => 2]],
                        schema(int_schema('a'), int_schema('b')),
                    ),
                    flow_context(config())->backend(),
                )
                ->toArray(),
        );
    }

    public function test_equal_on_literal(): void
    {
        static::assertSame(
            [
                ['a' => 1, 'b' => 2],
            ],
            new ScalarFunctionFilterTransformer(ref('b')->equals(lit(2)))
                ->transform(
                    array_to_rows(
                        [['a' => 1, 'b' => 1], ['a' => 1, 'b' => 2]],
                        schema(int_schema('a'), int_schema('b')),
                    ),
                    flow_context(config())->backend(),
                )
                ->toArray(),
        );
    }

    public function test_greater_than(): void
    {
        static::assertSame(
            [
                ['a' => 1, 'b' => 2],
            ],
            new ScalarFunctionFilterTransformer(ref('b')->greaterThan(ref('a')))
                ->transform(
                    array_to_rows([['a' => 1, 'b' => 2]], schema(int_schema('a'), int_schema('b'))),
                    flow_context(config())->backend(),
                )
                ->toArray(),
        );
    }

    public function test_greater_than_or_equal(): void
    {
        static::assertSame(
            [
                ['a' => 1, 'b' => 1],
                ['a' => 1, 'b' => 2],
            ],
            new ScalarFunctionFilterTransformer(ref('b')->greaterThanEqual(ref('a')))
                ->transform(
                    array_to_rows(
                        [['a' => 1, 'b' => 1], ['a' => 1, 'b' => 2]],
                        schema(int_schema('a'), int_schema('b')),
                    ),
                    flow_context(config())->backend(),
                )
                ->toArray(),
        );
    }

    public function test_less_than(): void
    {
        static::assertSame(
            [
                ['a' => 1, 'b' => 2],
            ],
            new ScalarFunctionFilterTransformer(ref('a')->lessThan(ref('b')))
                ->transform(
                    array_to_rows(
                        [['a' => 1, 'b' => 1], ['a' => 1, 'b' => 2]],
                        schema(int_schema('a'), int_schema('b')),
                    ),
                    flow_context(config())->backend(),
                )
                ->toArray(),
        );
    }

    public function test_less_than_equal(): void
    {
        static::assertSame(
            [
                ['a' => 1, 'b' => 1],
                ['a' => 1, 'b' => 2],
            ],
            new ScalarFunctionFilterTransformer(ref('a')->lessThanEqual(ref('b')))
                ->transform(
                    array_to_rows(
                        [['a' => 1, 'b' => 1], ['a' => 1, 'b' => 2]],
                        schema(int_schema('a'), int_schema('b')),
                    ),
                    flow_context(config())->backend(),
                )
                ->toArray(),
        );
    }

    public function test_not_equal(): void
    {
        static::assertSame(
            [
                ['a' => 1, 'b' => 2],
            ],
            new ScalarFunctionFilterTransformer(ref('a')->notEquals(ref('b')))
                ->transform(
                    array_to_rows(
                        [['a' => 1, 'b' => 1], ['a' => 1, 'b' => 2]],
                        schema(int_schema('a'), int_schema('b')),
                    ),
                    flow_context(config())->backend(),
                )
                ->toArray(),
        );
    }

    public function test_not_same(): void
    {
        static::assertSame(
            [
                ['a' => 1, 'b' => 2],
            ],
            new ScalarFunctionFilterTransformer(ref('a')->notSame(ref('b')))
                ->transform(
                    array_to_rows(
                        [['a' => 1, 'b' => 1], ['a' => 1, 'b' => 2]],
                        schema(int_schema('a'), int_schema('b')),
                    ),
                    flow_context(config())->backend(),
                )
                ->toArray(),
        );
    }

    public function test_same(): void
    {
        static::assertSame(
            [
                ['a' => 1, 'b' => 1],
            ],
            new ScalarFunctionFilterTransformer(ref('a')->same(ref('b')))
                ->transform(
                    array_to_rows(
                        [['a' => 1, 'b' => 1], ['a' => 1, 'b' => 2]],
                        schema(int_schema('a'), int_schema('b')),
                    ),
                    flow_context(config())->backend(),
                )
                ->toArray(),
        );
    }

    public function test_a_non_boolean_predicate_is_rejected_at_bind(): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessageIsOrContains('filter() requires a predicate returning boolean');

        new ScalarFunctionFilterTransformer(ref('score'))->transform(array_to_rows([
            ['score' => 1],
            ['score' => null],
        ], schema(int_schema('score', nullable: true))), flow_context(config())->backend());
    }

    public function test_a_null_propagating_predicate_over_a_nullable_column_is_accepted(): void
    {
        static::assertSame(
            [
                ['score' => 11],
            ],
            new ScalarFunctionFilterTransformer(ref('score')->greaterThan(lit(10)))
                ->transform(array_to_rows([
                    ['score' => 11],
                    ['score' => 2],
                    ['score' => null],
                ], schema(int_schema('score', nullable: true))), flow_context(config())->backend())
                ->toArray(),
        );
    }

    public function test_an_empty_batch_is_bound_against_its_own_schema(): void
    {
        $this->expectException(SchemaDefinitionNotFoundException::class);

        new ScalarFunctionFilterTransformer(ref('missing')->equals(lit(1)))->transform(
            rows(schema()),
            flow_context(config())->backend(),
        );
    }

    public function test_bind_refuses_an_expand_in_the_predicate(): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessageIsOrContains(
            'filter() cannot contain array_expand(), it turns one row into many rows. Expand with withColumn() first, then use the new column.',
        );

        new ScalarFunctionFilterTransformer(ref('tags')->expand()->equals(lit('x')))->bind(ListColumnsMother::schema());
    }

    public function test_bind_refuses_a_root_expand_over_booleans(): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessageIsOrContains(
            'filter() cannot contain array_expand(), it turns one row into many rows. Expand with withColumn() first, then use the new column.',
        );

        new ScalarFunctionFilterTransformer(ref('flags')->expand())->bind(ListColumnsMother::schema());
    }

    public function test_the_bound_transformer_keeps_the_rows_its_predicate_matches(): void
    {
        $input = schema(int_schema('a'));
        $bound = new ScalarFunctionFilterTransformer(ref('a')->greaterThan(lit(1)))->bind($input)->step;

        static::assertInstanceOf(ScalarFunctionFilterTransformer::class, $bound);
        static::assertSame(
            [['a' => 2], ['a' => 3]],
            $bound
                ->transform(array_to_rows([
                    ['a' => 1],
                    ['a' => 2],
                    ['a' => 3],
                ], $input), flow_context(config())->backend())
                ->toArray(),
        );
    }

    public function test_describe_round_trips(): void
    {
        $transformer = new ScalarFunctionFilterTransformer(ref('id')->greaterThan(lit(1)));
        $rebuilt = DescribeRoundTrip::rebuilt($transformer);
        $rows = array_to_rows(
            [['id' => 1, 'name' => 'a'], ['id' => 2, 'name' => 'b'], ['id' => 3, 'name' => 'c']],
            schema(int_schema('id'), str_schema('name')),
        );
        $schema = schema(int_schema('id'), str_schema('name'));

        static::assertSame(
            StepRoundTrip::transformed($transformer, $schema, $rows, flow_context()),
            StepRoundTrip::transformed($rebuilt, $schema, $rows, flow_context()),
        );
    }

    public function test_describe_round_trips_the_narrowed_output(): void
    {
        static::assertEquals(
            NullableColumnsMother::onlyBNullable(),
            DescribeRoundTrip::rebuilt(new ScalarFunctionFilterTransformer(ref('a')->isNotNull())->bind(
                NullableColumnsMother::bothNullable(),
            )->step)
                ->transform(array_to_rows([[
                    'a' => 1,
                    'b' => null,
                ]], NullableColumnsMother::bothNullable()), flow_context(config())->backend())
                ->schema(),
        );
    }
}
