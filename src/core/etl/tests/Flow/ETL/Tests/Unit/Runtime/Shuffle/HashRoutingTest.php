<?php

declare(strict_types=1);

namespace Flow\ETL\Tests\Unit\Runtime\Shuffle;

use Flow\ETL\Runtime\Shuffle\BucketNames;
use Flow\ETL\Runtime\Shuffle\HashRouting;
use Flow\ETL\Runtime\Task\HashedInputs;
use Flow\ETL\Runtime\Task\HashPartition;
use Flow\ETL\Tests\Context\ShuffleScenarios;
use Flow\ETL\Tests\FlowTestCase;

use function Flow\ETL\DSL\flow_context;
use function Flow\Types\DSL\type_float;

final class HashRoutingTest extends FlowTestCase
{
    public function test_output_partitions_on_the_keys_into_the_left_shuffle(): void
    {
        static::assertEquals(new HashPartition(['k'], 'shuffle-r-0', 4, 1, [
            0 => type_float(),
        ]), HashRouting::left(['k'], [0 => type_float()])->output(new BucketNames('r'), 4, 2, 1));
    }

    public function test_output_of_a_right_routing_partitions_into_the_right_shuffle(): void
    {
        static::assertEquals(new HashPartition(['id'], 'shuffle-r-1', 4, 1, [
            0 => type_float(),
        ]), HashRouting::right(['id'], [0 => type_float()])->output(new BucketNames('r'), 4, 2, 1));
    }

    public function test_inputs_collect_each_bucket_in_split_order_and_drop_the_empty_ones(): void
    {
        static::assertEquals(
            [
                new HashedInputs([['shuffle-r-0-0-0', 'shuffle-r-0-1-0']], [5]),
                new HashedInputs([['shuffle-r-0-0-2']], [5]),
            ],
            HashRouting::left(['k'])->inputs(
                [[
                    1 => ShuffleScenarios::partitioned([0 => 3, 1 => 0]),
                    0 => ShuffleScenarios::partitioned([0 => 2, 2 => 5]),
                ]],
                4,
                new BucketNames('r'),
                ShuffleScenarios::storage(),
                flow_context(),
            ),
        );
    }

    public function test_inputs_hold_one_bucket_with_rows_on_any_side(): void
    {
        static::assertEquals(
            [
                new HashedInputs([['shuffle-r-0-0-0'], []], [4, 0]),
                new HashedInputs([['shuffle-r-0-0-1'], ['shuffle-r-1-0-1']], [1, 2]),
                new HashedInputs([[], ['shuffle-r-1-0-2']], [0, 9]),
            ],
            HashRouting::left(['k'])->inputs(
                [
                    [0 => ShuffleScenarios::partitioned([0 => 4, 1 => 1])],
                    [0 => ShuffleScenarios::partitioned([1 => 2, 2 => 9])],
                ],
                3,
                new BucketNames('r'),
                ShuffleScenarios::storage(),
                flow_context(),
            ),
        );
    }

    public function test_it_routes_into_wave_two_and_leaves_no_bucket_of_its_own(): void
    {
        static::assertFalse(HashRouting::left(['k'])->handsBack());
        static::assertSame([], HashRouting::left(['k'])->bucketsToRemove(new BucketNames('r')));
    }
}
