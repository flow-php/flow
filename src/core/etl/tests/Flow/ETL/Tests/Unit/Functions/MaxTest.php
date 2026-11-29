<?php

declare(strict_types=1);

namespace Flow\ETL\Tests\Unit\Functions;

use DateTimeImmutable;
use Flow\ETL\Functions\ReferenceResolver;
use Flow\ETL\Tests\Context\AggregatorFixtures;
use Flow\ETL\Tests\Context\AggregatorRoundTrip;
use Flow\ETL\Tests\FlowTestCase;

use function array_map;
use function Flow\ETL\DSL\array_to_rows;
use function Flow\ETL\DSL\datetime_schema;
use function Flow\ETL\DSL\float_schema;
use function Flow\ETL\DSL\flow_context;
use function Flow\ETL\DSL\int_schema;
use function Flow\ETL\DSL\max;
use function Flow\ETL\DSL\ref;
use function Flow\ETL\DSL\schema;
use function Flow\ETL\DSL\str_schema;
use function Flow\Types\DSL\type_datetime;

final class MaxTest extends FlowTestCase
{
    public function test_describe_round_trips(): void
    {
        [$original, $copy] = AggregatorRoundTrip::aggregated(max(ref('v')));

        static::assertSame($original, $copy);
    }

    public function test_references_returns_the_aggregated_reference(): void
    {
        static::assertEquals([ref('int')], max(ref('int'))->references());
    }

    public function test_aggregation_max_from_numeric_values(): void
    {
        $aggregator = max(ref('int'));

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
            array_to_rows([['int' => '55']], schema(str_schema('int'))),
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

        static::assertSame(55, $aggregator->value());
    }

    public function test_aggregation_max_including_null_value(): void
    {
        $aggregator = max(ref('int'));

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

        static::assertSame(30, $aggregator->value());
    }

    public function test_aggregation_max_with_datetime_values(): void
    {
        $aggregator = max(ref('datetime'));

        $aggregator->aggregate(
            array_to_rows([[
                'datetime' => type_datetime()->cast('2021-01-01 00:00:00'),
            ]], schema(datetime_schema('datetime'))),
            [0],
            flow_context()->backend(),
        );
        $aggregator->aggregate(
            array_to_rows([[
                'datetime' => type_datetime()->cast('2021-01-02 00:00:00'),
            ]], schema(datetime_schema('datetime'))),
            [0],
            flow_context()->backend(),
        );
        $aggregator->aggregate(
            array_to_rows([[
                'datetime' => type_datetime()->cast('2021-01-03 00:00:00'),
            ]], schema(datetime_schema('datetime'))),
            [0],
            flow_context()->backend(),
        );
        $aggregator->aggregate(
            array_to_rows([[
                'datetime' => type_datetime()->cast('2021-01-04 00:00:00'),
            ]], schema(datetime_schema('datetime'))),
            [0],
            flow_context()->backend(),
        );

        static::assertEquals(new DateTimeImmutable('2021-01-04 00:00:00'), $aggregator->value());
    }

    public function test_aggregation_max_with_float_result(): void
    {
        $aggregator = max(ref('int'));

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
            array_to_rows([['int' => 30.5]], schema(float_schema('int'))),
            [0],
            flow_context()->backend(),
        );
        $aggregator->aggregate(
            array_to_rows([['int' => 25]], schema(int_schema('int'))),
            [0],
            flow_context()->backend(),
        );

        static::assertSame(30.5, $aggregator->value());
    }

    public function test_aggregation_max_with_integer_result(): void
    {
        $aggregator = max(ref('int'));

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

        static::assertSame(40, $aggregator->value());
    }

    public function test_with_children_rebuilds_the_aggregate_with_the_given_reference(): void
    {
        $aggregate = max(ref('a'));

        static::assertEquals([ref('a')], $aggregate->children());

        $rebuilt = $aggregate->withChildren([ref('b')]);

        static::assertNotSame($aggregate, $rebuilt);
        static::assertEquals([ref('b')], $rebuilt->references());
    }

    public function test_output_name_is_the_alias_or_the_suffixed_column(): void
    {
        static::assertSame('int_max', max(ref('int'))->outputName());
        static::assertSame('highest', max(ref('int')->as('highest'))->outputName());
    }

    public function test_max_of_nothing_is_null(): void
    {
        static::assertNull(max(ref('int'))->value());
    }

    public function test_max_over_an_int_column_declares_optional_integer(): void
    {
        static::assertSame(
            '?integer',
            (new ReferenceResolver())
                ->resolve(max(ref('int')), schema(int_schema('int')))
                ->returns()
                ->toString(),
        );
    }

    public function test_aggregate_reads_only_given_indices(): void
    {
        $aggregator = max(ref('v'));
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

        static::assertSame(2.0, $aggregator->value());
    }

    public function test_merge_of_two_halves_equals_one_pass(): void
    {
        $rows = array_to_rows(array_map(static fn(mixed $v): array => ['v' => $v], [
            0.5,
            1.25,
            2.0,
            3.0,
        ]), schema(float_schema('v')));
        $onePass = max(ref('v'));
        $onePass->aggregate($rows, [0, 1, 2, 3], flow_context()->backend());
        $left = AggregatorFixtures::bound(max(ref('v')), $rows->schema());
        $left->aggregate($rows, [0, 1], flow_context()->backend());
        $right = AggregatorFixtures::bound(max(ref('v')), $rows->schema());
        $right->aggregate($rows, [2, 3], flow_context()->backend());

        $left->merge($right->partial(), flow_context()->backend());

        static::assertSame($onePass->value(), $left->value());
    }

    public function test_merge_into_an_empty_half_takes_the_other_value(): void
    {
        $right = AggregatorFixtures::bound(max(ref('v')), schema(float_schema('v')));
        $right->aggregate(array_to_rows([['v' => 1.5]], schema(float_schema('v'))), [0], flow_context()->backend());
        $left = AggregatorFixtures::bound(max(ref('v')), schema(float_schema('v')));
        $left->merge(
            AggregatorFixtures::bound(max(ref('v')), schema(float_schema('v')))->partial(),
            flow_context()->backend(),
        );
        $left->merge($right->partial(), flow_context()->backend());

        static::assertSame(1.5, $left->value());
    }

    public function test_max_keeps_an_integer_above_2_to_the_53(): void
    {
        $aggregator = max(ref('v'));
        $aggregator->aggregate(
            array_to_rows([['v' => 9007199254740993], ['v' => 1]], schema(int_schema('v'))),
            [0, 1],
            flow_context()->backend(),
        );

        static::assertSame(9007199254740993, $aggregator->value());
    }

    public function test_max_of_an_integer_and_a_float_keeps_the_integer(): void
    {
        $aggregator = max(ref('v'));
        $aggregator->aggregate(
            array_to_rows([['v' => 2.5]], schema(float_schema('v'))),
            [0],
            flow_context()->backend(),
        );
        $aggregator->aggregate(array_to_rows([['v' => 40]], schema(int_schema('v'))), [0], flow_context()->backend());

        static::assertSame(40, $aggregator->value());
    }

    public function test_merge_keeps_an_integer_above_2_to_the_53(): void
    {
        $right = AggregatorFixtures::bound(max(ref('v')), schema(int_schema('v')));
        $right->aggregate(
            array_to_rows([['v' => 9007199254740993]], schema(int_schema('v'))),
            [0],
            flow_context()->backend(),
        );
        $left = AggregatorFixtures::bound(max(ref('v')), schema(int_schema('v')));
        $left->aggregate(array_to_rows([['v' => 1]], schema(int_schema('v'))), [0], flow_context()->backend());

        $left->merge($right->partial(), flow_context()->backend());

        static::assertSame(9007199254740993, $left->value());
    }
}
