<?php

declare(strict_types=1);

namespace Flow\ETL\Tests\Unit\Functions;

use Flow\ETL\Functions\ReferenceResolver;
use Flow\ETL\Tests\Context\AggregatorFixtures;
use Flow\ETL\Tests\Context\AggregatorRoundTrip;
use Flow\ETL\Tests\FlowTestCase;

use function array_map;
use function Flow\ETL\DSL\array_to_rows;
use function Flow\ETL\DSL\flow_context;
use function Flow\ETL\DSL\int_schema;
use function Flow\ETL\DSL\last;
use function Flow\ETL\DSL\ref;
use function Flow\ETL\DSL\schema;
use function Flow\ETL\DSL\str_schema;

final class LastTest extends FlowTestCase
{
    public function test_describe_round_trips(): void
    {
        [$original, $copy] = AggregatorRoundTrip::aggregated(last(ref('v')));

        static::assertSame($original, $copy);
    }

    public function test_references_returns_the_aggregated_reference(): void
    {
        static::assertEquals([ref('value')], last(ref('value'))->references());
    }

    public function test_aggregation_last_value(): void
    {
        $aggregator = last(ref('int'));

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

        static::assertSame('25', $aggregator->value());
    }

    public function test_aggregation_last_value_when_nothing_aggregated(): void
    {
        $aggregator = last(ref('int'));

        static::assertNull($aggregator->value());
        static::assertSame('int_last', $aggregator->outputName());
    }

    public function test_with_children_rebuilds_the_aggregate_with_the_given_reference(): void
    {
        $aggregate = last(ref('a'));

        static::assertEquals([ref('a')], $aggregate->children());

        $rebuilt = $aggregate->withChildren([ref('b')]);

        static::assertNotSame($aggregate, $rebuilt);
        static::assertEquals([ref('b')], $rebuilt->references());
    }

    public function test_last_over_an_int_column_declares_optional_integer(): void
    {
        static::assertSame(
            '?integer',
            (new ReferenceResolver())
                ->resolve(last(ref('v')), schema(int_schema('v')))
                ->returns()
                ->toString(),
        );
    }

    public function test_aggregate_reads_only_given_indices(): void
    {
        $aggregator = last(ref('v'));
        $aggregator->aggregate(
            array_to_rows(array_map(static fn(mixed $v): array => ['v' => $v], [1, 2, 3, 4]), schema(int_schema('v'))),
            [1, 3],
            flow_context()->backend(),
        );

        static::assertSame(4, $aggregator->value());
    }

    public function test_merge_of_two_halves_equals_one_pass(): void
    {
        $rows = array_to_rows(array_map(static fn(mixed $v): array => ['v' => $v], [
            1,
            2,
            3,
            4,
        ]), schema(int_schema('v')));
        $onePass = last(ref('v'));
        $onePass->aggregate($rows, [0, 1, 2, 3], flow_context()->backend());
        $left = AggregatorFixtures::bound(last(ref('v')), $rows->schema());
        $left->aggregate($rows, [0, 1], flow_context()->backend());
        $right = last(ref('v'));
        $right->aggregate($rows, [2, 3], flow_context()->backend());

        $left->merge($right->partial(), flow_context()->backend());

        static::assertSame($onePass->value(), $left->value());
    }

    public function test_merge_after_a_null_only_half_takes_the_null(): void
    {
        $rows = array_to_rows([
            ['v' => 1],
            ['v' => 2],
            ['v' => null],
            ['v' => null],
        ], schema(int_schema('v', nullable: true)));
        $left = AggregatorFixtures::bound(last(ref('v')), $rows->schema());
        $left->aggregate($rows, [0, 1], flow_context()->backend());
        $right = last(ref('v'));
        $right->aggregate($rows, [2, 3], flow_context()->backend());

        $left->merge($right->partial(), flow_context()->backend());

        static::assertNull($left->value());
    }

    public function test_a_merged_value_counts_as_found_in_the_next_partial(): void
    {
        $rows = array_to_rows([['v' => 1]], schema(int_schema('v')));
        $source = last(ref('v'));
        $source->aggregate($rows, [0], flow_context()->backend());
        $middle = AggregatorFixtures::bound(last(ref('v')), $rows->schema());
        $middle->merge($source->partial(), flow_context()->backend());
        $target = AggregatorFixtures::bound(last(ref('v')), $rows->schema());

        $target->merge($middle->partial(), flow_context()->backend());

        static::assertSame(1, $target->value());
    }

    public function test_merge_with_an_empty_half_keeps_the_value(): void
    {
        $rows = array_to_rows([['v' => 1]], schema(int_schema('v')));
        $left = AggregatorFixtures::bound(last(ref('v')), $rows->schema());
        $left->aggregate($rows, [0], flow_context()->backend());

        $left->merge(last(ref('v'))->partial(), flow_context()->backend());

        static::assertSame(1, $left->value());
    }
}
