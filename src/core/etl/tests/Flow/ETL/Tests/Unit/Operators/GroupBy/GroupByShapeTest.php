<?php

declare(strict_types=1);

namespace Flow\ETL\Tests\Unit\Operators\GroupBy;

use Flow\ETL\Foundation\Exception\SchemaDefinitionNotFoundException;
use Flow\ETL\Functions\AggregatingFunction;
use Flow\ETL\Functions\Reference\References;
use Flow\ETL\Operators\GroupBy;
use Flow\ETL\Operators\GroupBy\Aggregators;
use Flow\ETL\Operators\GroupBy\GroupByShape;
use Flow\ETL\Tests\FlowTestCase;
use Flow\ETL\Tests\Mother\NullableColumnsMother;
use Generator;
use PHPUnit\Framework\Attributes\DataProvider;

use function Flow\ETL\DSL\average;
use function Flow\ETL\DSL\collect;
use function Flow\ETL\DSL\collect_unique;
use function Flow\ETL\DSL\first;
use function Flow\ETL\DSL\float_schema;
use function Flow\ETL\DSL\int_schema;
use function Flow\ETL\DSL\last;
use function Flow\ETL\DSL\max;
use function Flow\ETL\DSL\min;
use function Flow\ETL\DSL\ref;
use function Flow\ETL\DSL\refs;
use function Flow\ETL\DSL\schema;
use function Flow\ETL\DSL\str_schema;
use function Flow\ETL\DSL\string_agg;
use function Flow\ETL\DSL\sum;

final class GroupByShapeTest extends FlowTestCase
{
    public function test_it_carries_the_input_the_bound_aggregators_and_the_output_schema(): void
    {
        $groupBy = new GroupBy(refs('country'), new Aggregators(sum(ref('age'))));

        $input = schema(str_schema('country'), int_schema('age'));
        $shape = GroupByShape::of($groupBy, $input);

        static::assertEquals($input, $shape->input);
        static::assertEquals($groupBy->aggregations()->resolved($input), $shape->aggregators);
        static::assertEquals(schema(str_schema('country'), float_schema('age_sum')), $shape->output);
    }

    public function test_it_refuses_a_group_column_the_input_does_not_declare(): void
    {
        $this->expectException(SchemaDefinitionNotFoundException::class);
        $this->expectExceptionMessageIsOrContains('Schema definition for column "missing" not found');

        GroupByShape::of(
            new GroupBy(refs('missing'), new Aggregators(sum(ref('age')))),
            schema(str_schema('country'), int_schema('age')),
        );
    }

    public function test_it_refuses_an_aggregation_over_a_column_the_input_does_not_declare(): void
    {
        $this->expectException(SchemaDefinitionNotFoundException::class);
        $this->expectExceptionMessageIsOrContains('Schema definition for column "missing" not found');

        GroupByShape::of(
            new GroupBy(refs('country'), new Aggregators(sum(ref('missing')))),
            schema(str_schema('country'), int_schema('age')),
        );
    }

    /**
     * @return Generator<string, array{AggregatingFunction, string}>
     */
    public static function nullOnlyForAnEmptyGroupOverV(): Generator
    {
        yield 'sum' => [sum(ref('v')), 'v_sum'];
        yield 'average' => [average(ref('v')), 'v_avg'];
        yield 'min' => [min(ref('v')), 'v_min'];
        yield 'max' => [max(ref('v')), 'v_max'];
        yield 'first' => [first(ref('v')), 'v_first'];
        yield 'last' => [last(ref('v')), 'v_last'];
    }

    /**
     * @return Generator<string, array{AggregatingFunction, string}>
     */
    public static function nullOnlyForAnEmptyGroupOverN(): Generator
    {
        yield 'sum' => [sum(ref('n')), 'n_sum'];
        yield 'average' => [average(ref('n')), 'n_avg'];
        yield 'min' => [min(ref('n')), 'n_min'];
        yield 'max' => [max(ref('n')), 'n_max'];
        yield 'first' => [first(ref('n')), 'n_first'];
        yield 'last' => [last(ref('n')), 'n_last'];
    }

    /**
     * @return Generator<string, array{AggregatingFunction, string, References}>
     */
    public static function neverNull(): Generator
    {
        foreach (['grouped' => refs('g'), 'global' => refs()] as $grouping => $refs) {
            yield $grouping . ' collect over v' => [collect(ref('v')), 'v_collection', $refs];
            yield $grouping . ' collect over n' => [collect(ref('n')), 'n_collection', $refs];
            yield $grouping . ' collect_unique over v' => [collect_unique(ref('v')), 'v_collection_unique', $refs];
            yield $grouping . ' collect_unique over n' => [collect_unique(ref('n')), 'n_collection_unique', $refs];
            yield $grouping . ' string_agg over s' => [string_agg(ref('s')), 's_str_agg', $refs];
            yield $grouping . ' string_agg over t' => [string_agg(ref('t')), 't_str_agg', $refs];
        }
    }

    #[DataProvider('nullOnlyForAnEmptyGroupOverV')]
    public function test_grouped_aggregate_of_a_non_null_column_is_not_nullable(
        AggregatingFunction $aggregator,
        string $column,
    ): void {
        static::assertFalse(
            GroupByShape::of(
                new GroupBy(refs('g'), new Aggregators($aggregator)),
                NullableColumnsMother::groupedValues(),
            )->output->get($column)->isNullable(),
        );
    }

    #[DataProvider('nullOnlyForAnEmptyGroupOverN')]
    public function test_grouped_aggregate_of_a_nullable_column_stays_nullable(
        AggregatingFunction $aggregator,
        string $column,
    ): void {
        static::assertTrue(
            GroupByShape::of(
                new GroupBy(refs('g'), new Aggregators($aggregator)),
                NullableColumnsMother::groupedValues(),
            )->output->get($column)->isNullable(),
        );
    }

    #[DataProvider('nullOnlyForAnEmptyGroupOverV')]
    public function test_global_aggregate_stays_nullable(AggregatingFunction $aggregator, string $column): void
    {
        static::assertTrue(
            GroupByShape::of(
                new GroupBy(refs(), new Aggregators($aggregator)),
                NullableColumnsMother::groupedValues(),
            )->output->get($column)->isNullable(),
        );
    }

    #[DataProvider('neverNull')]
    public function test_collect_is_never_nullable(
        AggregatingFunction $aggregator,
        string $column,
        References $refs,
    ): void {
        static::assertFalse(
            GroupByShape::of(
                new GroupBy($refs, new Aggregators($aggregator)),
                NullableColumnsMother::groupedValues(),
            )->output->get($column)->isNullable(),
        );
    }

    public function test_pivot_cells_stay_nullable(): void
    {
        static::assertTrue(
            new GroupBy(refs('g'), new Aggregators(sum(ref('v'))))
                ->pivotSchema(NullableColumnsMother::groupedValues(), ['x'], sum(ref('v')))
                ->get('x')
                ->isNullable(),
        );
    }
}
