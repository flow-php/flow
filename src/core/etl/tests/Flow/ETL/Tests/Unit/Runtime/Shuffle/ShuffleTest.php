<?php

declare(strict_types=1);

namespace Flow\ETL\Tests\Unit\Runtime\Shuffle;

use Flow\ETL\Foundation\Describe\Rebuild;
use Flow\ETL\Foundation\StageName;
use Flow\ETL\Foundation\VoidProgress;
use Flow\ETL\Functions\Join\Condition\Any;
use Flow\ETL\Functions\Join\Condition\Equal;
use Flow\ETL\Functions\Join\Expression;
use Flow\ETL\Kernels\HashJoin\JoinKeys;
use Flow\ETL\Kernels\Sort\MemorySortConfig;
use Flow\ETL\Operators\Processor\Distribution;
use Flow\ETL\Operators\Processor\MemorySortProcessor;
use Flow\ETL\Operators\Processor\OffsetProcessor;
use Flow\ETL\Operators\Processor\TopNProcessor;
use Flow\ETL\Runtime\Shuffle\BucketNames;
use Flow\ETL\Runtime\Shuffle\ColumnsRouting;
use Flow\ETL\Runtime\Shuffle\HashRouting;
use Flow\ETL\Runtime\Shuffle\RangeRouting;
use Flow\ETL\Runtime\Shuffle\Shuffle;
use Flow\ETL\Runtime\Shuffle\SingleRouting;
use Flow\ETL\Runtime\Task\TaskInput;
use Flow\ETL\Tests\Context\ShuffleScenarios;
use Flow\ETL\Tests\Context\StageEntries;
use Flow\ETL\Tests\Double\FixedRandomValueGenerator;
use Flow\ETL\Tests\FlowTestCase;
use Flow\ETL\Tests\Mother\HashJoinMother;
use Flow\ETL\Values\Join\JoinType;
use LogicException;
use PHPUnit\Framework\Attributes\TestWith;

use function array_keys;
use function array_map;
use function count;
use function Flow\ETL\DSL\float_schema;
use function Flow\ETL\DSL\flow_context;
use function Flow\ETL\DSL\int_schema;
use function Flow\ETL\DSL\join_on;
use function Flow\ETL\DSL\ref;
use function Flow\ETL\DSL\schema;
use function Flow\Types\DSL\type_float;

final class ShuffleTest extends FlowTestCase
{
    public function test_a_clustered_distribution_with_partial_and_final_hashes_between_them(): void
    {
        $partial = new OffsetProcessor(1);
        $final = new OffsetProcessor(2);
        $shuffle = Shuffle::of(Distribution::clustered(['k'], $partial, $final), new OffsetProcessor(3));

        static::assertEquals(HashRouting::left(['k']), $shuffle->routing);
        static::assertSame([$partial], $shuffle->map);
        static::assertSame([$final], $shuffle->reduce);
        static::assertNull($shuffle->join);
    }

    public function test_a_clustered_distribution_without_partial_reduces_with_the_step(): void
    {
        $step = new OffsetProcessor(3);
        $shuffle = Shuffle::of(Distribution::clustered(['k', 'v']), $step);

        static::assertEquals(HashRouting::left(['k', 'v']), $shuffle->routing);
        static::assertSame([], $shuffle->map);
        static::assertSame([$step], $shuffle->reduce);
    }

    public function test_a_single_distribution_maps_the_partial_and_reduces_the_final_in_the_parent(): void
    {
        $partial = new OffsetProcessor(1);
        $final = new OffsetProcessor(2);
        $step = new OffsetProcessor(3);

        static::assertEquals(
            new Shuffle(new ColumnsRouting(), [$partial], [$final]),
            Shuffle::of(Distribution::single($partial, $final), $step),
        );
        static::assertEquals(
            new Shuffle(new ColumnsRouting(), [$step], [$step]),
            Shuffle::of(Distribution::single(), $step),
        );
    }

    public function test_an_ordered_distribution_ranges_with_the_step_per_split(): void
    {
        $step = new MemorySortProcessor([ref('id')->asc()]);

        static::assertEquals(
            new Shuffle(new RangeRouting([ref('id')->asc()]), [$step]),
            Shuffle::of(Distribution::ordered([ref('id')->asc()], new VoidProgress()), $step),
        );
    }

    public function test_a_co_partitioned_join_hashes_both_inputs_in_the_keys_compared_type(): void
    {
        $join = HashJoinMother::resident(join_on(['k' => 'id'], 'r_'), JoinType::inner)->bind(
            schema(int_schema('k')),
            schema(float_schema('id')),
        )->step;
        $shuffle = Shuffle::of(Distribution::coPartitioned(new JoinKeys(['k'], ['id'])), $join);

        static::assertEquals(
            [
                HashRouting::left(['k'], [0 => type_float()]),
                HashRouting::right(['id'], [
                    0 => type_float(),
                ]),
            ],
            $shuffle->routings(),
        );
        static::assertSame($join, $shuffle->join);
        static::assertSame([], $shuffle->map);
        static::assertSame([], $shuffle->reduce);
    }

    public function test_only_a_single_routing_with_a_parent_reduce_gathers(): void
    {
        static::assertTrue(new Shuffle(new ColumnsRouting(), [], [new OffsetProcessor(1)])->gathers());
        static::assertFalse(new Shuffle(new ColumnsRouting(), [new OffsetProcessor(1)])->gathers());
        static::assertFalse(new Shuffle(HashRouting::left(['k']), [], [new OffsetProcessor(1)])->gathers());
    }

    /**
     * @param list<list<string>> $ids
     */
    #[TestWith([JoinType::inner, [['shuffle-r-0-0-1', 'shuffle-r-1-0-1']]])]
    #[TestWith([JoinType::left, [['shuffle-r-0-0-0'], ['shuffle-r-0-0-1', 'shuffle-r-1-0-1']]])]
    #[TestWith([JoinType::left_anti, [['shuffle-r-0-0-0'], ['shuffle-r-0-0-1', 'shuffle-r-1-0-1']]])]
    #[TestWith([JoinType::right, [['shuffle-r-0-0-1', 'shuffle-r-1-0-1'], ['shuffle-r-1-0-2']]])]
    public function test_inputs_keep_only_the_buckets_whose_join_type_can_emit_a_row(JoinType $type, array $ids): void
    {
        $left = ShuffleScenarios::partitioned([0 => 4, 1 => 1]);
        $right = ShuffleScenarios::partitioned([1 => 2, 2 => 9]);

        $inputs = new Shuffle(HashRouting::left(['k']), join: ShuffleScenarios::join($type))->inputs(
            [[0 => $left], [0 => $right]],
            3,
            new BucketNames('r'),
            ShuffleScenarios::storage(),
            flow_context(),
        );

        static::assertCount(count($ids), $inputs);
        static::assertSame($ids, array_map(static fn(TaskInput $input): array => $input->ids(), $inputs));
    }

    public function test_inputs_without_a_join_are_the_routing_inputs(): void
    {
        static::assertCount(3, new Shuffle(HashRouting::left(['k']))->inputs(
            [
                [0 => ShuffleScenarios::partitioned([0 => 4, 1 => 1])],
                [0 => ShuffleScenarios::partitioned([1 => 2, 2 => 9])],
            ],
            3,
            new BucketNames('r'),
            ShuffleScenarios::storage(),
            flow_context(),
        ));
    }

    public function test_rebuilt_processors_are_lists(): void
    {
        $description = new Shuffle(new ColumnsRouting(), [new OffsetProcessor(1)], [new OffsetProcessor(2)])
            ->describe()
            ?->normalize();

        static::assertIsArray($description);

        $description['data']['map'] = [5 => $description['data']['map'][0] ?? null];
        $description['data']['reduce'] = [5 => $description['data']['reduce'][0] ?? null];
        $rebuilt = new Rebuild()->of($description, Shuffle::class);

        static::assertSame([0], array_keys($rebuilt->map));
        static::assertSame([0], array_keys($rebuilt->reduce));
    }

    public function test_the_description_is_null_when_a_processor_does_not_describe(): void
    {
        static::assertNull(new Shuffle(new ColumnsRouting(), [
            new TopNProcessor([ref('id')->asc()], 2, new MemorySortConfig(), new FixedRandomValueGenerator('x')),
        ])->describe());
        static::assertNotNull(new Shuffle(new ColumnsRouting(), [new OffsetProcessor(1)])->describe());
    }

    #[TestWith(['clustered'])]
    #[TestWith(['co-partitioned'])]
    #[TestWith(['single'])]
    public function test_every_distribution_hands_its_stage_to_the_shuffle(string $distribution): void
    {
        $stage = StageEntries::startedRun()->throttle->stage(StageName::group_by);
        $join = HashJoinMother::resident(join_on(['k' => 'id'], 'r_'), JoinType::inner)->bind(
            schema(int_schema('k')),
            schema(float_schema('id')),
        )->step;

        $shuffle = match ($distribution) {
            'clustered' => Shuffle::of(Distribution::clustered(['k'], progress: $stage), new OffsetProcessor(1)),
            'co-partitioned' => Shuffle::of(Distribution::coPartitioned(new JoinKeys(['k'], ['id']), $stage), $join),
            'single' => Shuffle::of(Distribution::single(progress: $stage), new OffsetProcessor(1)),
            default => throw new LogicException('a distribution factory of this test'),
        };

        static::assertSame($stage, $shuffle->progress);
    }

    public function test_a_shuffle_keeps_the_stage_of_the_step_it_splits_and_never_describes_it(): void
    {
        $stage = StageEntries::startedRun()->throttle->stage(StageName::sort);
        $step = new MemorySortProcessor([ref('id')->asc()]);

        $shuffle = Shuffle::of(Distribution::ordered([ref('id')->asc()], $stage), $step);

        static::assertSame($stage, $shuffle->progress);
        static::assertEquals(
            Shuffle::of(Distribution::ordered([ref('id')->asc()], new VoidProgress()), $step)->describe(),
            $shuffle->describe(),
        );
    }

    public function test_reducing_also_keeps_every_earlier_reduce_step(): void
    {
        $first = new OffsetProcessor(1);
        $second = new OffsetProcessor(2);
        $window = new OffsetProcessor(3);

        static::assertSame(
            [$first, $second, $window],
            new Shuffle(new ColumnsRouting(), [], [$first, $second])->reducingAlso($window)->reduce,
        );
    }

    public function test_a_join_without_equality_keys_hashes_with_no_key_types(): void
    {
        $join = HashJoinMother::resident(
            Expression::on(new Any(new Equal('k', 'k'), new Equal('l', 'r'))),
            JoinType::inner,
        )->bind(schema(int_schema('k'), int_schema('l')), schema(int_schema('k'), int_schema('r')))->step;

        static::assertEquals(
            [HashRouting::left(['k']), HashRouting::right(['k'])],
            Shuffle::of(Distribution::coPartitioned(new JoinKeys(['k'], ['k'])), $join)->routings(),
        );
    }

    public function test_a_shuffle_that_reduces_also_keeps_every_field_and_appends_the_step(): void
    {
        $progress = StageEntries::startedRun()->throttle->stage(StageName::window);
        $map = new OffsetProcessor(1);
        $reduce = new OffsetProcessor(2);
        $window = new OffsetProcessor(3);
        $join = HashJoinMother::resident(join_on(['k' => 'k']), JoinType::inner);
        $shuffle = new Shuffle(SingleRouting::counts(), [$map], [$reduce], $join, new ColumnsRouting(), $progress);

        $also = $shuffle->reducingAlso($window);

        static::assertSame([$shuffle->routing, [$map], [$reduce, $window], $join, $shuffle->right, $progress], [
            $also->routing,
            $also->map,
            $also->reduce,
            $also->join,
            $also->right,
            $also->progress,
        ]);
    }
}
