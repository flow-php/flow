<?php

declare(strict_types=1);

namespace Flow\ETL\Tests\Unit\Functions;

use Flow\ETL\Foundation\Calculator\Rounding;
use Flow\ETL\Foundation\StageName;
use Flow\ETL\Foundation\VoidProgress;
use Flow\ETL\Functions\Average;
use Flow\ETL\Functions\TotalsByGroup;
use Flow\ETL\Tests\Context\AggregatorRoundTrip;
use Flow\ETL\Tests\Double\ProgressSpy;
use Flow\ETL\Tests\FlowTestCase;
use Flow\ETL\Tests\Mother\RowsMother;
use Flow\ETL\Values\Column\PhpBackend;
use PHPUnit\Framework\Attributes\TestWith;

use function array_fill;
use function array_map;
use function Flow\ETL\DSL\array_to_rows;
use function Flow\ETL\DSL\average;
use function Flow\ETL\DSL\float_schema;
use function Flow\ETL\DSL\flow_context;
use function Flow\ETL\DSL\int_schema;
use function Flow\ETL\DSL\ref;
use function Flow\ETL\DSL\schema;
use function Flow\ETL\DSL\str_schema;
use function Flow\ETL\DSL\window;
use function range;

final class AverageTest extends FlowTestCase
{
    public function test_describe_round_trips(): void
    {
        [$original, $copy] = AggregatorRoundTrip::aggregated(average(ref('v'), 3, Rounding::DOWN, true));

        static::assertSame($original, $copy);
    }

    public function test_references_returns_the_aggregated_reference(): void
    {
        static::assertEquals([ref('int')], average(ref('int'))->references());
    }

    public function test_aggregation_average_from_numeric_values(): void
    {
        $aggregator = average(ref('int'));

        $aggregator->aggregate(
            array_to_rows([['int' => '10']], schema(str_schema('int'))),
            [0],
            flow_context()->backend(),
        );
        $aggregator->aggregate(
            array_to_rows([['int' => '20']], schema(str_schema('int'))),
            [0],
            flow_context()->backend(),
        );
        $aggregator->aggregate(
            array_to_rows([['int' => '30']], schema(str_schema('int'))),
            [0],
            flow_context()->backend(),
        );
        $aggregator->aggregate(
            array_to_rows([['int' => '25']], schema(str_schema('int'))),
            [0],
            flow_context()->backend(),
        );
        $aggregator->aggregate(
            array_to_rows([[
                'not_int' => null,
            ]], schema(str_schema('not_int', nullable: true))),
            [0],
            flow_context()->backend(),
        );

        static::assertSame(21.25, $aggregator->value());
    }

    public function test_aggregation_average_including_null_value(): void
    {
        $aggregator = average(ref('int'));

        $aggregator->aggregate(
            array_to_rows([['int' => 10]], schema(int_schema('int'))),
            [0],
            flow_context()->backend(),
        );
        $aggregator->aggregate(
            array_to_rows([['int' => 20]], schema(int_schema('int'))),
            [0],
            flow_context()->backend(),
        );
        $aggregator->aggregate(
            array_to_rows([['int' => 30]], schema(int_schema('int'))),
            [0],
            flow_context()->backend(),
        );
        $aggregator->aggregate(
            array_to_rows([[
                'int' => null,
            ]], schema(int_schema('int', nullable: true))),
            [0],
            flow_context()->backend(),
        );

        static::assertSame(20.0, $aggregator->value());
    }

    public function test_aggregation_average_with_float_result(): void
    {
        $aggregator = average(ref('int'));

        $aggregator->aggregate(
            array_to_rows([['int' => 10]], schema(int_schema('int'))),
            [0],
            flow_context()->backend(),
        );
        $aggregator->aggregate(
            array_to_rows([['int' => 20]], schema(int_schema('int'))),
            [0],
            flow_context()->backend(),
        );
        $aggregator->aggregate(
            array_to_rows([['int' => 30]], schema(int_schema('int'))),
            [0],
            flow_context()->backend(),
        );
        $aggregator->aggregate(
            array_to_rows([['int' => 25]], schema(int_schema('int'))),
            [0],
            flow_context()->backend(),
        );

        static::assertSame(21.25, $aggregator->value());
    }

    public function test_aggregation_average_with_integer_result(): void
    {
        $aggregator = average(ref('int'));

        $aggregator->aggregate(
            array_to_rows([['int' => 10]], schema(int_schema('int'))),
            [0],
            flow_context()->backend(),
        );
        $aggregator->aggregate(
            array_to_rows([['int' => 20]], schema(int_schema('int'))),
            [0],
            flow_context()->backend(),
        );
        $aggregator->aggregate(
            array_to_rows([['int' => 30]], schema(int_schema('int'))),
            [0],
            flow_context()->backend(),
        );
        $aggregator->aggregate(
            array_to_rows([['int' => 40]], schema(int_schema('int'))),
            [0],
            flow_context()->backend(),
        );

        static::assertSame(25.0, $aggregator->value());
    }

    public function test_default_average_rounds_to_two_decimals(): void
    {
        $aggregator = average(ref('int'));

        $aggregator->aggregate(
            array_to_rows([['int' => 1], ['int' => 2], ['int' => 2]], schema(int_schema('int'))),
            [0, 1, 2],
            flow_context()->backend(),
        );

        static::assertSame(1.67, $aggregator->value());
    }

    public function test_aggregation_average_of_nothing_is_null(): void
    {
        static::assertNull(average(ref('int'))->value());
    }

    public function test_window_function_average_on_partitioned_rows(): void
    {
        static::assertSame(
            42.6,
            average(ref('value'))
                ->over(window())
                ->values(
                    array_to_rows(
                        [
                            ['id' => 1, 'value' => 1],
                            ['id' => 2, 'value' => 100],
                            ['id' => 3, 'value' => 25],
                            ['id' => 4, 'value' => 64],
                            ['id' => 5, 'value' => 23],
                        ],
                        schema(int_schema('id'), int_schema('value')),
                    ),
                    flow_context()->backend(),
                    new VoidProgress(),
                )[0],
        );
    }

    public function test_window_function_average_of_a_missing_reference_is_null(): void
    {
        static::assertSame(
            [null, null],
            average(ref('missing_column'))
                ->over(window())
                ->values(
                    array_to_rows([
                        ['id' => 1],
                        ['id' => 2],
                    ], schema(int_schema('id'))),
                    flow_context()->backend(),
                    new VoidProgress(),
                ),
        );
    }

    public function test_with_children_rebuilds_the_aggregate_with_the_given_reference(): void
    {
        $aggregate = average(ref('a'));

        static::assertEquals([ref('a')], $aggregate->children());

        $rebuilt = $aggregate->withChildren([ref('b')]);

        static::assertNotSame($aggregate, $rebuilt);
        static::assertEquals([ref('b')], $rebuilt->references());
    }

    public function test_aggregate_reads_only_given_indices(): void
    {
        $aggregator = average(ref('v'));
        $aggregator->aggregate(
            array_to_rows(array_map(static fn(mixed $v): array => ['v' => $v], [
                0.5,
                1.25,
                2.0,
                3.0,
            ]), schema(float_schema('v'))),
            [0, 2],
            flow_context()->backend(),
        );

        static::assertSame(1.25, $aggregator->value());
    }

    public function test_merge_of_two_halves_equals_one_pass(): void
    {
        $rows = array_to_rows(array_map(static fn(mixed $v): array => ['v' => $v], [
            0.5,
            1.25,
            2.0,
            3.0,
        ]), schema(float_schema('v')));
        $onePass = average(ref('v'));
        $onePass->aggregate($rows, [0, 1, 2, 3], flow_context()->backend());
        $left = average(ref('v'));
        $left->aggregate($rows, [0, 1], flow_context()->backend());
        $right = average(ref('v'));
        $right->aggregate($rows, [2, 3], flow_context()->backend());

        $left->merge($right->partial(), flow_context()->backend());

        static::assertSame($onePass->value(), $left->value());
    }

    #[TestWith([false])]
    #[TestWith([true])]
    public function test_ten_tenths_average_to_a_tenth(bool $exact): void
    {
        $aggregator = average(ref('v'), 17, exact: $exact);
        $aggregator->aggregate(array_to_rows(array_fill(0, 10, [
            'v' => 0.1,
        ]), schema(float_schema('v'))), range(0, 9), flow_context()->backend());

        // naive IEEE summation would give 0.09999999999999999
        static::assertSame(0.1, $aggregator->value());
    }

    public function test_merged_partial_averages_keep_their_compensation(): void
    {
        $left = average(ref('v'), 17);
        $right = average(ref('v'), 17);
        $rows = array_to_rows(array_fill(0, 5, ['v' => 0.1]), schema(float_schema('v')));
        $left->aggregate($rows, range(0, 4), flow_context()->backend());
        $right->aggregate($rows, range(0, 4), flow_context()->backend());

        $left->merge($right->partial(), flow_context()->backend());

        static::assertSame(0.1, $left->value());
    }

    public function test_reports_a_long_partition_to_the_progress(): void
    {
        $progress = new ProgressSpy();

        average(ref('id'))
            ->over(window())
            ->values(RowsMother::sequentialIds(2500), flow_context()->backend(), $progress->stage(StageName::window));

        static::assertSame(
            [['window', 1000], ['window', 1000], ['window', 500], ['window', 1000], ['window', 1000], ['window', 500]],
            $progress->advancedCalls(),
        );
    }

    public function test_a_constructed_average_rounds_to_two_decimals(): void
    {
        $aggregator = new Average(ref('int'));

        $aggregator->aggregate(
            array_to_rows([['int' => 1], ['int' => 2], ['int' => 2]], schema(int_schema('int'))),
            [0, 1, 2],
            flow_context()->backend(),
        );

        static::assertSame(1.67, $aggregator->value());
    }

    public function test_a_group_of_only_nulls_averages_to_null(): void
    {
        $backend = new PhpBackend();
        $schema = schema(str_schema('k'), int_schema('v', nullable: true));
        $rows = array_to_rows([['k' => 'a', 'v' => 1], ['k' => 'b', 'v' => null], ['k' => 'a', 'v' => 2]], $schema);
        $averages = new TotalsByGroup(average(ref('v')), $backend->groupedTotals());

        $averages->aggregateGroups($rows, $backend->groupTable(['k'], $schema)->assign($rows), $backend);

        static::assertSame([1.5, null], $averages->groupValues(2, $backend)->values());
    }
}
