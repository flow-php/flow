<?php

declare(strict_types=1);

namespace Flow\ETL\Tests\Unit\Runtime\Launcher;

use Flow\ETL\Foundation\Hash\HashAlgorithm;
use Flow\ETL\Foundation\NativePHPRandomValueGenerator;
use Flow\ETL\Functions\Join\Condition\Any;
use Flow\ETL\Functions\Join\Condition\Equal;
use Flow\ETL\Functions\Join\Expression;
use Flow\ETL\IO\Extractor\Criteria;
use Flow\ETL\IO\Extractor\Reader;
use Flow\ETL\IO\Loader;
use Flow\ETL\Kernels\Sort\MemorySortConfig;
use Flow\ETL\Operators\GroupBy;
use Flow\ETL\Operators\GroupBy\Aggregators;
use Flow\ETL\Operators\Join\CrossJoin;
use Flow\ETL\Operators\Processor;
use Flow\ETL\Operators\Processor\BatchingProcessor;
use Flow\ETL\Operators\Processor\CollectingProcessor;
use Flow\ETL\Operators\Processor\CountingProcessor;
use Flow\ETL\Operators\Processor\DistinctProcessor;
use Flow\ETL\Operators\Processor\GroupByAggregationProcessor;
use Flow\ETL\Operators\Processor\MemorySortProcessor;
use Flow\ETL\Operators\Processor\OffsetProcessor;
use Flow\ETL\Operators\Processor\TopNProcessor;
use Flow\ETL\Operators\Processor\WindowProcessor;
use Flow\ETL\Operators\Transformer;
use Flow\ETL\Operators\Transformer\AddRowIndex\StartFrom;
use Flow\ETL\Operators\Transformer\AddRowIndexTransformer;
use Flow\ETL\Operators\Transformer\LimitTransformer;
use Flow\ETL\Operators\Transformer\PruneColumnsTransformer;
use Flow\ETL\Operators\Transformer\RenameColumnTransformer;
use Flow\ETL\Operators\Transformer\ScalarFunctionFilterTransformer;
use Flow\ETL\Operators\Transformer\ScalarFunctionTransformer;
use Flow\ETL\Operators\Transformer\UntilTransformer;
use Flow\ETL\Planning\Logical\LogicalPlan;
use Flow\ETL\Planning\Logical\Node\Aggregate;
use Flow\ETL\Planning\Logical\Node\Collect;
use Flow\ETL\Planning\Logical\Node\Read;
use Flow\ETL\Planning\Logical\Node\Result;
use Flow\ETL\Planning\Physical\JoinStep;
use Flow\ETL\Planning\Physical\PipelineSteps;
use Flow\ETL\Planning\Physical\PlannedNodes;
use Flow\ETL\Planning\Physical\TransactionGroup;
use Flow\ETL\Runtime\Executor\PartitionedOutputHasher;
use Flow\ETL\Runtime\Executor\RunCounts;
use Flow\ETL\Runtime\Executor\StepRunner;
use Flow\ETL\Runtime\Launcher\Capacity;
use Flow\ETL\Runtime\Launcher\CutReason;
use Flow\ETL\Runtime\Launcher\LaunchCut;
use Flow\ETL\Runtime\Launcher\ProcessLauncher;
use Flow\ETL\Runtime\Shuffle\ColumnsRouting;
use Flow\ETL\Runtime\Shuffle\HashRouting;
use Flow\ETL\Runtime\Shuffle\ShuffleLaunch;
use Flow\ETL\Runtime\Shuffle\SingleRouting;
use Flow\ETL\Storage\Floe\FloeSerializer;
use Flow\ETL\Storage\MemoryRowsStorage;
use Flow\ETL\Storage\PsrRowsStorage;
use Flow\ETL\Tests\Context\GroupByContext;
use Flow\ETL\Tests\Context\IdRows;
use Flow\ETL\Tests\Context\PipelineStepList;
use Flow\ETL\Tests\Context\ShuffleScenarios;
use Flow\ETL\Tests\Double\ArrayCache;
use Flow\ETL\Tests\Double\RecordingErrorHandler;
use Flow\ETL\Tests\Double\RecordingSplittableExtractor;
use Flow\ETL\Tests\Double\RecordingTransaction;
use Flow\ETL\Tests\Double\RunningCountTransformer;
use Flow\ETL\Tests\Double\SpyLoader;
use Flow\ETL\Tests\Double\SpyTransformer;
use Flow\ETL\Tests\Double\UnenumerableSum;
use Flow\ETL\Tests\FlowTestCase;
use Flow\ETL\Tests\Mother\HashJoinMother;
use Flow\ETL\Tests\Mother\LaunchCutMother;
use Flow\ETL\Tests\Mother\NodeMother;
use Flow\ETL\Tests\Mother\PhysicalPlanMother;
use Flow\ETL\Tests\Mother\PipelinesMother;
use Flow\ETL\Tests\Mother\RepartitionProcessorMother;
use Flow\ETL\Tests\Mother\RowsMother;
use Flow\ETL\Values\BatchSize;
use Flow\ETL\Values\Column\PhpBackend;
use Flow\ETL\Values\Join\JoinType;
use Generator;
use PHPUnit\Framework\Attributes\DataProvider;

use function array_map;
use function Flow\ETL\DSL\array_to_rows;
use function Flow\ETL\DSL\config;
use function Flow\ETL\DSL\config_builder;
use function Flow\ETL\DSL\count;
use function Flow\ETL\DSL\data_frame;
use function Flow\ETL\DSL\flow_context;
use function Flow\ETL\DSL\from_array;
use function Flow\ETL\DSL\from_rows;
use function Flow\ETL\DSL\hash_group_by;
use function Flow\ETL\DSL\int_schema;
use function Flow\ETL\DSL\lit;
use function Flow\ETL\DSL\ref;
use function Flow\ETL\DSL\refs;
use function Flow\ETL\DSL\row_number;
use function Flow\ETL\DSL\schema;
use function Flow\ETL\DSL\str_schema;
use function Flow\ETL\DSL\sum;
use function Flow\ETL\DSL\window;
use function Flow\Filesystem\DSL\path;
use function Flow\Floe\DSL\from_floe;
use function Flow\Floe\DSL\to_floe;
use function Flow\Types\DSL\type_instance_of;
use function Flow\Types\DSL\type_integer;
use function range;

final class LaunchCutTest extends FlowTestCase
{
    /**
     * @return Generator<string, array{JoinStep|TransactionGroup|Transformer}>
     */
    public static function unsafe_steps(): Generator
    {
        yield 'row index' => [new AddRowIndexTransformer('i', StartFrom::ONE)];
        yield 'stateful' => [new RunningCountTransformer('seen')];
        yield 'cross join' => [new JoinStep(
            new CrossJoin(),
            PhysicalPlanMother::reading(from_rows(array_to_rows([['name' => 'a']], schema(str_schema('name'))))),
        )];
        yield 'transaction group' => [new TransactionGroup(new RecordingTransaction(), [new SpyLoader()])];
    }

    public function test_a_processor_ends_the_prefix(): void
    {
        $filter = new ScalarFunctionFilterTransformer(ref('id')->greaterThan(lit(2)));
        $processor = new BatchingProcessor(new BatchSize(2));
        $prefix = LaunchCutMother::of(PipelinesMother::source(), $filter, $processor);

        static::assertSame([$filter], $prefix->steps->steps);
        static::assertNull($prefix->localLimit);
        static::assertSame(CutReason::processor, $prefix->end);
        static::assertSame($processor, $prefix->from());
        static::assertSame([$processor], $prefix->rest->steps);
        static::assertNull($prefix->stage);
        static::assertSame(1, $prefix->consumed);
        static::assertTrue($prefix->parentReadsColumns);
    }

    public function test_every_step_ships(): void
    {
        $filter = new ScalarFunctionFilterTransformer(ref('id')->greaterThan(lit(2)));
        $column = new ScalarFunctionTransformer('twice', ref('id')->multiply(lit(2)));
        $prefix = LaunchCutMother::of(PipelinesMother::source(), $filter, $column);

        static::assertSame([$filter, $column], $prefix->steps->steps);
        static::assertSame(CutReason::end, $prefix->end);
        static::assertNull($prefix->from());
        static::assertTrue($prefix->rest->isEmpty());
    }

    public function test_an_undescribable_step_ends_the_prefix_before_itself(): void
    {
        $filter = new ScalarFunctionFilterTransformer(ref('id')->greaterThan(lit(2)));
        $spy = new SpyTransformer();
        $rename = new RenameColumnTransformer('id', 'key');
        $prefix = LaunchCutMother::of(PipelinesMother::source(), $filter, $spy, $rename);

        static::assertSame([$filter], $prefix->steps->steps);
        static::assertSame(CutReason::undescribable, $prefix->end);
        static::assertSame($spy, $prefix->from());
        static::assertSame([$spy, $rename], $prefix->rest->steps);
    }

    #[DataProvider('unsafe_steps')]
    public function test_a_per_split_unsafe_step_ends_the_prefix_before_itself(
        JoinStep|TransactionGroup|Transformer $unsafe,
    ): void {
        $filter = new ScalarFunctionFilterTransformer(ref('id')->greaterThan(lit(2)));
        $prefix = LaunchCutMother::of(PipelinesMother::source(), $filter, $unsafe);

        static::assertSame([$filter], $prefix->steps->steps);
        static::assertSame(CutReason::unsafe, $prefix->end);
        static::assertSame($unsafe, $prefix->from());
        static::assertSame([$unsafe], $prefix->rest->steps);
    }

    public function test_a_limit_ships_as_the_local_copy_and_starts_the_rest(): void
    {
        $filter = new ScalarFunctionFilterTransformer(ref('id')->greaterThan(lit(2)));
        $limit = new LimitTransformer(3);
        $rename = new RenameColumnTransformer('id', 'key');
        $prefix = LaunchCutMother::of(PipelinesMother::source(), $filter, $limit, $rename);

        static::assertSame([$filter], $prefix->steps->steps);
        static::assertSame($limit, $prefix->localLimit);
        static::assertSame(CutReason::limit, $prefix->end);
        static::assertSame($limit, $prefix->from());
        static::assertSame([$limit, $rename], $prefix->rest->steps);
    }

    public function test_until_ends_the_cut_without_a_local_copy(): void
    {
        $until = new UntilTransformer(ref('id')->lessThan(lit(5)));
        $prefix = LaunchCutMother::of(PipelinesMother::source(), $until);

        static::assertSame([], $prefix->steps->steps);
        static::assertNull($prefix->localLimit);
        static::assertSame(CutReason::limit, $prefix->end);
        static::assertSame($until, $prefix->from());
        static::assertSame([$until], $prefix->rest->steps);
    }

    public function test_a_loader_in_a_raw_plan_stays_in_the_parent(): void
    {
        $filter = new ScalarFunctionFilterTransformer(ref('id')->greaterThan(lit(2)));
        $loader = to_floe(path('file:///tmp/out-{part}.floe'));
        $prefix = LaunchCutMother::cut(PipelinesMother::plan([$filter, $loader], described: false));

        static::assertSame([$filter], $prefix->steps->steps);
        static::assertSame(CutReason::raw, $prefix->end);
        static::assertSame($loader, $prefix->from());
        static::assertSame([$loader], $prefix->rest->steps);
    }

    public function test_a_loader_before_a_limit_stays_in_the_parent(): void
    {
        $loader = to_floe(path('file:///tmp/out-{part}.floe'));
        $limit = new LimitTransformer(3);
        $prefix = LaunchCutMother::of(PipelinesMother::source(), $loader, $limit);

        static::assertSame([], $prefix->steps->steps);
        static::assertSame(CutReason::loader, $prefix->end);
        static::assertSame($loader, $prefix->from());
        static::assertSame([$loader, $limit], $prefix->rest->steps);
    }

    public function test_a_loader_before_a_limit_behind_a_streaming_processor_stays_in_the_parent(): void
    {
        $filter = new ScalarFunctionFilterTransformer(ref('id')->greaterThan(lit(2)));
        $loader = to_floe(path('file:///tmp/out-{part}.floe'));
        $prefix = LaunchCutMother::of(
            PipelinesMother::source(),
            $filter,
            $loader,
            new OffsetProcessor(1),
            new LimitTransformer(3),
        );

        static::assertSame([$filter], $prefix->steps->steps);
        static::assertSame(CutReason::loader, $prefix->end);
        static::assertSame($loader, $prefix->from());
    }

    public function test_a_file_loader_with_part_ships(): void
    {
        $filter = new ScalarFunctionFilterTransformer(ref('id')->greaterThan(lit(2)));
        $loader = to_floe(path('file:///tmp/out/part-{part}.floe'));
        $prefix = LaunchCutMother::countingOnly(PipelinesMother::source(), $filter, $loader);

        static::assertSame([$filter, $loader], $prefix->steps->steps);
        static::assertSame(CutReason::end, $prefix->end);
        static::assertNull($prefix->from());
        static::assertFalse($prefix->parentReadsColumns);
    }

    public function test_a_file_loader_without_part_stays_in_the_parent(): void
    {
        $filter = new ScalarFunctionFilterTransformer(ref('id')->greaterThan(lit(2)));
        $loader = to_floe(path('file:///tmp/out.floe'));
        $prefix = LaunchCutMother::countingOnly(PipelinesMother::source(), $filter, $loader);

        static::assertSame([$filter], $prefix->steps->steps);
        static::assertSame(CutReason::single, $prefix->end);
        static::assertSame($loader, $prefix->from());
        static::assertTrue($prefix->parentReadsColumns);
    }

    public function test_a_count_only_cut_hashes_in_the_workers_with_the_hasher_of_the_run(): void
    {
        $filter = new ScalarFunctionFilterTransformer(ref('id')->greaterThan(lit(2)));
        $source = PipelinesMother::source();
        $hashing = new RunCounts(new PartitionedOutputHasher(refs(ref('date'), ref('country')), HashAlgorithm::xxh128));

        static::assertEquals(
            SingleRouting::digest(
                new PartitionedOutputHasher(refs(ref('date'), ref('country')), HashAlgorithm::xxh128),
            ),
            LaunchCutMother::countingOnly($source, $filter)->routing($hashing),
        );
        static::assertEquals(SingleRouting::counts(), LaunchCutMother::countingOnly($source, $filter)->routing(null));
        static::assertEquals(
            SingleRouting::counts(),
            LaunchCutMother::countingOnly($source, $filter)->routing(new RunCounts()),
        );
        static::assertEquals(new ColumnsRouting(), LaunchCutMother::of($source, $filter)->routing($hashing));
    }

    public function test_rows_cross_unless_the_plan_counts_only_and_nothing_remains(): void
    {
        $filter = new ScalarFunctionFilterTransformer(ref('id')->greaterThan(lit(2)));
        $source = PipelinesMother::source();

        static::assertFalse(LaunchCutMother::countingOnly($source, $filter)->parentReadsColumns);
        static::assertTrue(LaunchCutMother::of($source, $filter)->parentReadsColumns);
        static::assertTrue(LaunchCutMother::countingOnly(
            $source,
            $filter,
            new BatchingProcessor(new BatchSize(2)),
        )->parentReadsColumns);
        static::assertTrue(LaunchCutMother::countingOnly(
            $source,
            $filter,
            new LimitTransformer(2),
        )->parentReadsColumns);
    }

    public function test_a_count_after_a_filter_hands_back_no_columns(): void
    {
        static::assertFalse(LaunchCutMother::of(
            PipelinesMother::source(),
            new ScalarFunctionFilterTransformer(ref('id')->greaterThan(lit(2))),
            new CountingProcessor(),
        )->parentReadsColumns);
    }

    public function test_a_count_after_a_part_file_loader_hands_back_no_columns(): void
    {
        static::assertFalse(LaunchCutMother::of(
            PipelinesMother::source(),
            new ScalarFunctionFilterTransformer(ref('id')->greaterThan(lit(2))),
            to_floe(path('file:///tmp/out/part-{part}.floe')),
            new CountingProcessor(),
        )->parentReadsColumns);
    }

    public function test_a_count_alone_hands_back_no_columns(): void
    {
        static::assertFalse(LaunchCutMother::of(
            PipelinesMother::source(),
            new CountingProcessor(),
        )->parentReadsColumns);
    }

    public function test_a_count_after_a_limit_reads_the_columns(): void
    {
        static::assertTrue(LaunchCutMother::of(
            PipelinesMother::source(),
            new ScalarFunctionFilterTransformer(ref('id')->greaterThan(lit(2))),
            new LimitTransformer(3),
            new CountingProcessor(),
        )->parentReadsColumns);
    }

    public function test_a_count_after_until_reads_the_columns(): void
    {
        static::assertTrue(LaunchCutMother::of(
            PipelinesMother::source(),
            new ScalarFunctionFilterTransformer(ref('id')->greaterThan(lit(2))),
            new UntilTransformer(ref('id')->lessThan(lit(5))),
            new CountingProcessor(),
        )->parentReadsColumns);
    }

    public function test_a_count_after_an_offset_in_the_parent_reads_the_columns(): void
    {
        static::assertTrue(LaunchCutMother::of(
            PipelinesMother::source(),
            new ScalarFunctionFilterTransformer(ref('id')->greaterThan(lit(2))),
            new OffsetProcessor(1),
            new CountingProcessor(),
        )->parentReadsColumns);
    }

    public function test_a_count_after_a_sort_with_a_limit_reads_the_columns(): void
    {
        static::assertTrue(ShuffleScenarios::prefix([
            new TopNProcessor(
                [ref('id')->asc()],
                2,
                new MemorySortConfig(),
                new NativePHPRandomValueGenerator(),
            )->bind(schema(int_schema('id')))->step,
            new CountingProcessor(),
        ])->parentReadsColumns);
    }

    public function test_a_count_after_a_hash_shuffle_reads_the_columns(): void
    {
        static::assertTrue(ShuffleScenarios::prefix([
            new DistinctProcessor(['id'])->bind(schema(int_schema('id')))->step,
            new CountingProcessor(),
        ])->parentReadsColumns);
    }

    public function test_a_count_in_a_later_pipeline_reads_the_columns(): void
    {
        static::assertTrue(LaunchCutMother::of(
            PipelinesMother::source(),
            new ScalarFunctionFilterTransformer(ref('id')->greaterThan(lit(2))),
            new CollectingProcessor(),
            new CountingProcessor(),
        )->parentReadsColumns);
    }

    public function test_a_count_after_a_loader_that_stays_reads_the_columns(): void
    {
        static::assertTrue(LaunchCutMother::of(
            PipelinesMother::source(),
            new ScalarFunctionFilterTransformer(ref('id')->greaterThan(lit(2))),
            to_floe(path('file:///tmp/out.floe')),
            new CountingProcessor(),
        )->parentReadsColumns);
    }

    public function test_until_resumes_the_parent_in_the_last_consumed_pipeline(): void
    {
        $limit = new LimitTransformer(1);
        $spy = new SpyTransformer();
        $plan = PipelinesMother::plan([new CollectingProcessor(), $limit, $spy], countsOnly: true);
        $prefix = LaunchCut::until($plan, new PipelineSteps(), null, CutReason::limit, $limit, 2, null);

        static::assertSame(2, $prefix->consumed);
        static::assertSame([$limit, $spy], $prefix->rest->steps);
        static::assertTrue($prefix->parentReadsColumns);
        static::assertFalse(LaunchCut::until(
            $plan,
            new PipelineSteps(),
            null,
            CutReason::end,
            null,
            2,
            null,
        )->parentReadsColumns);
    }

    public function test_the_steps_run_in_process_without_the_local_limit(): void
    {
        $filter = new ScalarFunctionFilterTransformer(ref('id')->greaterThan(lit(0)));
        $source = PipelinesMother::source();
        $plan = PipelinesMother::plan([$filter, new LimitTransformer(3)], $source);
        $prefix = LaunchCutMother::cut($plan);

        $ran = IdRows::ids(new StepRunner()->steps(
            $prefix->steps,
            $source->extract(flow_context()->backend(), new Criteria()),
            flow_context(),
            $source,
        ));
        $rest = IdRows::ids(new StepRunner()->steps(
            $prefix->rest,
            $source->extract(flow_context()->backend(), new Criteria()),
            flow_context(),
        ));

        static::assertSame(range(1, 10), $ran);
        static::assertSame([1, 2, 3], $rest);
        static::assertSame(
            [ScalarFunctionFilterTransformer::class, LimitTransformer::class],
            PipelineStepList::classes($plan->root()),
        );
    }

    public function test_shipped_is_the_steps_then_the_local_copy(): void
    {
        $rename = new RenameColumnTransformer('a', 'b');
        $limit = new LimitTransformer(5);

        static::assertSame(
            [$rename],
            new LaunchCut(new PipelineSteps([$rename]), null, new PipelineSteps(), CutReason::end, false)->shipped(),
        );
        static::assertSame(
            [$rename, $limit],
            new LaunchCut(
                new PipelineSteps([$rename]),
                $limit,
                new PipelineSteps(),
                CutReason::limit,
                false,
            )->shipped(),
        );
    }

    public function test_a_planned_plan_is_cut_at_its_leaf_pipelines_first_processor(): void
    {
        $root = new Collect(NodeMother::sort(
            new Aggregate(
                NodeMother::read(PipelinesMother::source()),
                new GroupBy(refs('id'), new Aggregators(count(ref('id')))),
            ),
            [ref('id')->asc()],
        ));
        $planned = new PlannedNodes();
        $logical = new LogicalPlan(new Result($root));
        config()->planner()->node($logical->root, $planned);

        $prefix = LaunchCut::leaf(config()->planner()->pipelines($logical, $planned));

        static::assertNotNull($prefix);
        static::assertSame(CutReason::processor, $prefix->end);
        static::assertSame(1, $prefix->consumed);
        static::assertInstanceOf(GroupByAggregationProcessor::class, $prefix->from());
        static::assertNull($prefix->stage);
    }

    public function test_a_planned_parallel_read_is_cut(): void
    {
        $root = new Collect(NodeMother::limit(NodeMother::read(PipelinesMother::source()), 2));
        $planned = new PlannedNodes();
        $logical = new LogicalPlan(new Result($root));
        config()->planner()->node($logical->root, $planned);

        $plan = config()->planner()->pipelines($logical, $planned);
        $prefix = LaunchCutMother::cut($plan);

        static::assertSame(CutReason::limit, $prefix->end);
        static::assertInstanceOf(LimitTransformer::class, $prefix->localLimit);
    }

    public function test_a_planned_parallel_read_with_an_offset_is_not_cut(): void
    {
        $root = new Collect(NodeMother::limit(new Read(PipelinesMother::source(), new Criteria(offset: 1)), 2));
        $planned = new PlannedNodes();
        $logical = new LogicalPlan(new Result($root));
        config()->planner()->node($logical->root, $planned);

        static::assertNull(LaunchCut::leaf(config()->planner()->pipelines($logical, $planned)));
    }

    public function test_a_planned_plain_read_is_not_cut(): void
    {
        $root = new Collect(NodeMother::limit(NodeMother::read(), 2));
        $planned = new PlannedNodes();
        $logical = new LogicalPlan(new Result($root));
        config()->planner()->node($logical->root, $planned);

        static::assertNull(LaunchCut::leaf(config()->planner()->pipelines($logical, $planned)));
    }

    public function test_a_planned_multi_pipeline_plan_is_cut_at_its_leaf_pipeline(): void
    {
        $root = NodeMother::sort(
            new Collect(NodeMother::sort(NodeMother::read(PipelinesMother::source()), [ref('id')->asc()])),
            [ref('id')->asc()],
        );
        $planned = new PlannedNodes();
        $logical = new LogicalPlan(new Result($root));
        config()->planner()->node($logical->root, $planned);

        $plan = config()->planner()->pipelines($logical, $planned);
        $prefix = LaunchCutMother::cut($plan);

        static::assertCount(3, $plan->pipelines());
        static::assertSame(CutReason::processor, $prefix->end);
        static::assertSame(1, $prefix->consumed);
    }

    public function test_a_planned_frame_is_cut_as_far_as_its_steps_ship(): void
    {
        $source = static fn(): RecordingSplittableExtractor => new RecordingSplittableExtractor(
            schema(int_schema('id')),
            [RowsMother::sequentialIds(4)],
        );
        $classes = static fn(array $steps): array => array_map(static fn(object $step): string => $step::class, $steps);

        $readOnly = LaunchCutMother::cut(PhysicalPlanMother::of(data_frame()->read($source())));
        $grouped = LaunchCutMother::cut(PhysicalPlanMother::of(
            data_frame()
                ->read($source())
                ->filter(ref('id')->greaterThan(lit(1)))
                ->withColumn('twice', ref('id')->multiply(lit(2)))
                ->groupBy(ref('twice'))
                ->aggregate(count(ref('id'))),
        ));
        $limited = LaunchCutMother::cut(PhysicalPlanMother::of(data_frame()->read($source())->limit(3)));
        $aggregated = LaunchCutMother::cut(PhysicalPlanMother::of(data_frame()
            ->read($source())
            ->aggregate([count(ref('id'))])));

        static::assertSame([], $readOnly->shipped());
        static::assertSame(CutReason::end, $readOnly->end);
        static::assertNull($readOnly->from());
        static::assertSame(
            [ScalarFunctionFilterTransformer::class, ScalarFunctionTransformer::class, PruneColumnsTransformer::class],
            $classes($grouped->shipped()),
        );
        static::assertSame(CutReason::processor, $grouped->end);
        static::assertInstanceOf(GroupByAggregationProcessor::class, $grouped->from());
        static::assertSame([LimitTransformer::class], $classes($limited->shipped()));
        static::assertSame(CutReason::limit, $limited->end);
        static::assertInstanceOf(LimitTransformer::class, $limited->from());
        static::assertSame([PruneColumnsTransformer::class], $classes($aggregated->shipped()));
        static::assertSame(CutReason::processor, $aggregated->end);
        static::assertInstanceOf(GroupByAggregationProcessor::class, $aggregated->from());
    }

    /**
     * @return Generator<string, array{Loader|Processor|Transformer}>
     */
    public static function order_sensitive_steps(): Generator
    {
        yield 'limit' => [new LimitTransformer(2)];
        yield 'until' => [new UntilTransformer(ref('id')->lessThan(lit(5)))];
        yield 'row index' => [new AddRowIndexTransformer('i', StartFrom::ONE)];
        yield 'stateful' => [new RunningCountTransformer('seen')];
        yield 'offset' => [new OffsetProcessor(1)];
    }

    public function test_a_read_that_cannot_be_cut_gets_no_prefix(): void
    {
        static::assertNull(LaunchCut::of(PipelinesMother::plan([], from_array([['id' => 1]])), flow_context()));
    }

    public function test_the_cut_runs_on_through_the_shuffle_the_launcher_adds(): void
    {
        $prefix = LaunchCut::of(
            PhysicalPlanMother::of(
                data_frame(config_builder()->launcher(new ProcessLauncher(new Capacity(slots: 2))))
                    ->read(new RecordingSplittableExtractor(schema(int_schema('id')), [RowsMother::sequentialIds(4)]))
                    ->filter(ref('id')->greaterThan(lit(1)))
                    ->withColumn('twice', ref('id')->multiply(lit(2)))
                    ->groupBy(ref('twice'))
                    ->aggregate(count(ref('id'))),
            ),
            flow_context(),
        );
        $stage = type_instance_of(ShuffleLaunch::class)->assert($prefix?->stage);

        static::assertNotNull($stage->shuffle);
        static::assertSame(
            [ScalarFunctionFilterTransformer::class, ScalarFunctionTransformer::class, PruneColumnsTransformer::class],
            array_map(static fn(object $step): string => $step::class, $prefix->steps->steps),
        );
        static::assertEquals(HashRouting::left(['twice']), $stage->shuffle->routing);
        static::assertSame(
            [GroupByAggregationProcessor::class],
            array_map(static fn(object $processor): string => $processor::class, $stage->shuffle->map),
        );
        static::assertSame(
            [GroupByAggregationProcessor::class],
            array_map(static fn(object $processor): string => $processor::class, $stage->shuffle->reduce),
        );
        static::assertSame(CutReason::end, $prefix->end);
        static::assertNull($prefix->from());
    }

    public function test_a_global_aggregate_is_cut_at_its_partials_and_the_parent_merges_them(): void
    {
        $prefix = LaunchCut::of(PhysicalPlanMother::of(data_frame(config_builder()->launcher(new ProcessLauncher(
            new Capacity(slots: 2),
        )))
            ->read(new RecordingSplittableExtractor(schema(int_schema('id')), [RowsMother::sequentialIds(4)]))
            ->aggregate([count(ref('id'))])), flow_context());
        $stage = type_instance_of(ShuffleLaunch::class)->assert($prefix?->stage);

        static::assertNotNull($stage->shuffle);
        static::assertSame(
            [PruneColumnsTransformer::class],
            array_map(static fn(object $step): string => $step::class, $prefix->steps->steps),
        );
        static::assertTrue($stage->shuffle->gathers());
        static::assertSame(
            [GroupByAggregationProcessor::class],
            array_map(static fn(object $processor): string => $processor::class, $stage->shuffle->map),
        );
        static::assertSame(CutReason::gather, $prefix->end);
        static::assertInstanceOf(GroupByAggregationProcessor::class, $prefix->from());
    }

    public function test_a_window_ships_with_its_repartition(): void
    {
        $repartition = RepartitionProcessorMother::inMemory(refs(ref('id')));
        $window = new WindowProcessor('rn', row_number()->over(window()->partitionBy(ref('id'))));
        $rename = new RenameColumnTransformer('rn', 'n');
        $prefix = ShuffleScenarios::prefix([$repartition, $window, $rename]);
        $stage = type_instance_of(ShuffleLaunch::class)->assert($prefix->stage);

        static::assertNotNull($stage->shuffle);
        static::assertEquals(HashRouting::left(['id']), $stage->shuffle->routing);
        static::assertSame([], $stage->shuffle->map);
        static::assertSame([$repartition, $window], $stage->shuffle->reduce);
        static::assertSame([$rename], $stage->steps->steps);
        static::assertSame(CutReason::end, $prefix->end);
        static::assertSame(2, $prefix->consumed);
    }

    public function test_a_plain_repartition_stays_in_the_parent(): void
    {
        $repartition = RepartitionProcessorMother::inMemory(refs(ref('id')));
        $prefix = ShuffleScenarios::prefix([$repartition, new RenameColumnTransformer('id', 'n')]);

        static::assertNull($prefix->stage);
        static::assertSame(CutReason::processor, $prefix->end);
        static::assertSame($repartition, $prefix->from());
        static::assertSame(1, $prefix->consumed);
    }

    #[DataProvider('order_sensitive_steps')]
    public function test_a_distinct_before_an_order_sensitive_step_stays_in_the_parent(
        Loader|Processor|Transformer $step,
    ): void {
        $distinct = new DistinctProcessor(['id'])->bind(schema(int_schema('id')))->step;
        $prefix = ShuffleScenarios::prefix([$distinct, new RenameColumnTransformer('id', 'n'), $step]);

        static::assertNull($prefix->stage);
        static::assertSame(CutReason::ordered, $prefix->end);
        static::assertSame($distinct, $prefix->from());
        static::assertSame($distinct, $prefix->rest->steps[0]);
        static::assertSame(1, $prefix->consumed);
        static::assertTrue(LaunchCut::orderSensitiveFollows(
            PipelinesMother::plan([
                $distinct,
                new RenameColumnTransformer('id', 'n'),
                $step,
            ])->pipelines(),
            $distinct,
        ));
    }

    public function test_a_distinct_without_an_order_sensitive_step_after_it_hashes_on_its_columns(): void
    {
        $distinct = new DistinctProcessor(['id'])->bind(schema(int_schema('id')))->step;

        static::assertEquals(
            HashRouting::left(['id']),
            type_instance_of(ShuffleLaunch::class)
                ->assert(ShuffleScenarios::prefix([
                    $distinct,
                    new RenameColumnTransformer('id', 'n'),
                ])->stage)
                ->shuffle
                ?->routing,
        );
        static::assertFalse(LaunchCut::orderSensitiveFollows(
            PipelinesMother::plan([
                new LimitTransformer(1),
                $distinct,
                new RenameColumnTransformer('id', 'n'),
            ])->pipelines(),
            $distinct,
        ));
    }

    public function test_a_distinct_ships_with_the_steps_after_it_in_its_own_pipeline(): void
    {
        $distinct = new DistinctProcessor(['id'])->bind(schema(int_schema('id')))->step;
        $rename = new RenameColumnTransformer('id', 'n');
        $filter = new ScalarFunctionFilterTransformer(ref('n')->greaterThan(lit(2)));

        static::assertSame(
            [$rename, $filter],
            type_instance_of(ShuffleLaunch::class)
                ->assert(ShuffleScenarios::prefix([$distinct, $rename, $filter])->stage)
                ->steps
                ->steps,
        );
    }

    public function test_a_group_by_before_a_limit_in_the_next_pipeline_stays_in_the_parent(): void
    {
        $prefix = type_instance_of(LaunchCut::class)->assert(LaunchCut::of(
            PhysicalPlanMother::of(
                data_frame(config_builder()->launcher(new ProcessLauncher(new Capacity(slots: 2))))
                    ->read(new RecordingSplittableExtractor(schema(int_schema('id')), [RowsMother::sequentialIds(4)]))
                    ->groupBy(ref('id'))
                    ->aggregate(count(ref('id')))
                    ->limit(2),
            ),
            flow_context(),
        ));

        static::assertNull($prefix->stage);
        static::assertSame(CutReason::ordered, $prefix->end);
        static::assertInstanceOf(GroupByAggregationProcessor::class, $prefix->from());
        static::assertSame(1, $prefix->consumed);
    }

    public function test_a_sort_between_a_group_by_and_a_limit_keeps_the_shuffle(): void
    {
        $prefix = type_instance_of(LaunchCut::class)->assert(LaunchCut::of(
            PhysicalPlanMother::of(
                data_frame(config_builder()->launcher(new ProcessLauncher(new Capacity(slots: 2))))
                    ->read(new RecordingSplittableExtractor(schema(int_schema('id')), [RowsMother::sequentialIds(4)]))
                    ->groupBy(ref('id'))
                    ->aggregate(count(ref('id')))
                    ->sortBy(ref('id_count'))
                    ->limit(2),
            ),
            flow_context(),
        ));

        static::assertEquals(
            HashRouting::left(['id']),
            type_instance_of(ShuffleLaunch::class)->assert($prefix->stage)->shuffle?->routing,
        );
    }

    public function test_a_sort_that_cannot_order_does_not_hide_the_limit_after_it(): void
    {
        $distinct = new DistinctProcessor(['id'])->bind(schema(int_schema('id')))->step;

        static::assertTrue(LaunchCut::orderSensitiveFollows(
            PipelinesMother::plan([
                $distinct,
                new MemorySortProcessor([]),
                new LimitTransformer(1),
            ])->pipelines(),
            $distinct,
        ));
        static::assertFalse(LaunchCut::orderSensitiveFollows(
            PipelinesMother::plan([
                $distinct,
                new MemorySortProcessor([ref('id')->asc()]),
                new LimitTransformer(1),
            ])->pipelines(),
            $distinct,
        ));
    }

    public function test_a_join_ships_with_the_steps_after_it(): void
    {
        $join = ShuffleScenarios::joinStep(JoinType::left);
        $rename = new RenameColumnTransformer('r_r', 'name');
        $prefix = ShuffleScenarios::prefix([$join, $rename]);
        $stage = type_instance_of(ShuffleLaunch::class)->assert($prefix->stage);

        static::assertSame($join->join, $stage->shuffle?->join);
        static::assertEquals(
            [
                HashRouting::left(['id'], [0 => type_integer()]),
                HashRouting::right(['id'], [
                    0 => type_integer(),
                ]),
            ],
            $stage->shuffle->routings(),
        );
        static::assertSame($join->join, $stage->join?->join);
        static::assertSame($join->right, $stage->join->right);
        static::assertSame([$rename], $stage->steps->steps);
        static::assertNull($stage->localLimit);
        static::assertSame(CutReason::end, $prefix->end);
        static::assertSame(2, $prefix->consumed);
    }

    public function test_a_non_equality_join_ships_without_a_hashed_shuffle_unless_it_is_a_right_join(): void
    {
        $right = PhysicalPlanMother::reading(from_array([['k' => 1, 'r' => 'x']]));
        $join = static fn(JoinType $type): JoinStep => new JoinStep(
            HashJoinMother::resident(Expression::on(new Any(new Equal('k', 'k'), new Equal('l', 'r'))), $type)->bind(
                ShuffleScenarios::leftSchema(),
                ShuffleScenarios::rightSchema(),
            )->step,
            $right,
        );
        $inner = $join(JoinType::inner);
        $rightJoin = $join(JoinType::right);

        static::assertNull(type_instance_of(ShuffleLaunch::class)->assert(ShuffleScenarios::prefix([
            $inner,
        ])->stage)->shuffle);

        $prefix = ShuffleScenarios::prefix([$rightJoin]);

        static::assertNull($prefix->stage);
        static::assertSame(CutReason::processor, $prefix->end);
        static::assertSame($rightJoin, $prefix->from());
        static::assertSame(1, $prefix->consumed);
    }

    public function test_an_unbound_join_does_not_ship(): void
    {
        $join = new JoinStep(
            HashJoinMother::resident(ShuffleScenarios::join(JoinType::inner)->expression, JoinType::inner),
            PhysicalPlanMother::reading(from_array([['k' => 1, 'r' => 'x']])),
        );

        $prefix = ShuffleScenarios::prefix([$join]);

        static::assertNull($prefix->stage);
        static::assertSame(CutReason::processor, $prefix->end);
        static::assertSame($join, $prefix->from());
        static::assertSame(1, $prefix->consumed);
    }

    public function test_a_group_by_ships_with_the_steps_after_it(): void
    {
        $filter = new ScalarFunctionFilterTransformer(ref('id')->greaterThan(lit(2)));
        $processor = GroupByContext::processor(
            new GroupBy(refs('id'), new Aggregators(sum(ref('id')))),
            flow_context(),
            schema(int_schema('id')),
        );
        $rename = new RenameColumnTransformer('id_sum', 'total');
        $prefix = ShuffleScenarios::prefix([$filter, $processor, $rename]);
        $stage = type_instance_of(ShuffleLaunch::class)->assert($prefix->stage);

        static::assertSame([$filter], $prefix->steps->steps);
        static::assertNotNull($stage->shuffle);
        static::assertEquals(HashRouting::left(['id']), $stage->shuffle->routing);
        static::assertInstanceOf(GroupByAggregationProcessor::class, $stage->shuffle->map[0] ?? null);
        static::assertInstanceOf(GroupByAggregationProcessor::class, $stage->shuffle->reduce[0] ?? null);
        static::assertSame([$rename], $stage->steps->steps);
        static::assertNull($stage->localLimit);
        static::assertSame(CutReason::end, $prefix->end);
        static::assertNull($prefix->from());
        static::assertTrue($prefix->rest->isEmpty());
        static::assertSame(2, $prefix->consumed);
        static::assertTrue($prefix->parentReadsColumns);
    }

    public function test_shuffle_answers_the_stage_and_where_the_parent_resumes(): void
    {
        $processor = GroupByContext::processor(
            new GroupBy(refs('id'), new Aggregators(sum(ref('id')))),
            flow_context(),
            schema(int_schema('id')),
        );
        $rename = new RenameColumnTransformer('id_sum', 'total');
        $prefix = ShuffleScenarios::prefix([$processor, $rename]);
        $stage = type_instance_of(ShuffleLaunch::class)->assert($prefix->stage);

        static::assertEquals(HashRouting::left(['id']), $stage->shuffle?->routing);
        static::assertSame([$rename], $stage->steps->steps);
        static::assertSame(CutReason::end, $prefix->end);
        static::assertNull($prefix->from());
        static::assertSame(2, $prefix->consumed);

        $batching = new BatchingProcessor(new BatchSize(2));
        $serial = ShuffleScenarios::prefix([$batching]);

        static::assertNull($serial->stage);
        static::assertSame(CutReason::processor, $serial->end);
        static::assertSame($batching, $serial->from());
        static::assertSame(1, $serial->consumed);
    }

    public function test_a_global_group_by_gathers_and_the_parent_finishes(): void
    {
        $filter = new ScalarFunctionFilterTransformer(ref('id')->greaterThan(lit(2)));
        $processor = GroupByContext::processor(
            new GroupBy(refs(), new Aggregators(sum(ref('id')))),
            flow_context(),
            schema(int_schema('id')),
        );
        $prefix = ShuffleScenarios::countingPrefix([$filter, $processor]);
        $stage = type_instance_of(ShuffleLaunch::class)->assert($prefix->stage);

        static::assertSame([$filter], $prefix->steps->steps);
        static::assertNotNull($stage->shuffle);
        static::assertInstanceOf(ColumnsRouting::class, $stage->shuffle->routing);
        static::assertTrue($stage->shuffle->gathers());
        static::assertInstanceOf(GroupByAggregationProcessor::class, $stage->shuffle->map[0] ?? null);
        static::assertNotSame($processor, $stage->shuffle->map[0]);
        static::assertSame([], $stage->steps->steps);
        static::assertSame(CutReason::gather, $prefix->end);
        static::assertSame($stage->shuffle->reduce[0] ?? null, $prefix->rest->breaker);
        static::assertSame($prefix->rest->breaker, $prefix->from());
        static::assertSame([], $prefix->rest->steps);
        static::assertNotSame($processor, $prefix->rest->breaker);
        static::assertSame(1, $prefix->consumed);
        static::assertTrue($prefix->parentReadsColumns);
    }

    public function test_a_per_operation_config_is_carried_by_the_shuffle(): void
    {
        static::assertSame(
            5,
            type_instance_of(GroupByAggregationProcessor::class)
                ->assert(
                    type_instance_of(ShuffleLaunch::class)
                        ->assert(ShuffleScenarios::prefix([
                            new GroupByAggregationProcessor(
                                new GroupBy(refs('id'), new Aggregators(sum(ref('id')))),
                                hash_group_by()
                                    ->storage(new MemoryRowsStorage())
                                    ->bucketsCount(5)
                                    ->build(path('memory://spill'), new PhpBackend()),
                                new NativePHPRandomValueGenerator(),
                            )->bind(schema(int_schema('id')))->step,
                        ])->stage)
                        ->shuffle
                        ->map[0] ?? null,
                )
                ->config
                ->bucketsCount,
        );
    }

    public function test_without_a_per_operation_config_the_shuffle_carries_the_frame_config(): void
    {
        static::assertSame(
            7,
            type_instance_of(GroupByAggregationProcessor::class)
                ->assert(
                    type_instance_of(ShuffleLaunch::class)
                        ->assert(ShuffleScenarios::prefix([
                            GroupByContext::processor(
                                new GroupBy(refs('id'), new Aggregators(sum(ref('id')))),
                                flow_context(
                                    config_builder()
                                        ->groupBy(hash_group_by()->storage(new MemoryRowsStorage())->bucketsCount(7))
                                        ->build(),
                                ),
                                schema(int_schema('id')),
                            ),
                        ])->stage)
                        ->shuffle
                        ->map[0] ?? null,
                )
                ->config
                ->bucketsCount,
        );
    }

    public function test_an_unbound_group_by_stays_in_the_parent(): void
    {
        $processor = GroupByContext::processor(
            new GroupBy(refs('id'), new Aggregators(sum(ref('id')))),
            flow_context(),
        );
        $prefix = ShuffleScenarios::prefix([$processor]);

        static::assertNull($prefix->stage);
        static::assertSame(CutReason::processor, $prefix->end);
        static::assertSame($processor, $prefix->rest->breaker);
        static::assertSame(1, $prefix->consumed);
    }

    public function test_a_group_by_with_a_custom_aggregator_stays_in_the_parent(): void
    {
        static::assertNull(ShuffleScenarios::prefix([
            GroupByContext::processor(
                new GroupBy(refs('id'), new Aggregators(new UnenumerableSum(ref('id'), lit(1)))),
                flow_context(),
                schema(int_schema('id')),
            ),
        ])->stage);
    }

    public function test_a_group_by_whose_storage_does_not_describe_stays_in_the_parent(): void
    {
        static::assertNull(ShuffleScenarios::prefix([
            GroupByContext::processor(
                new GroupBy(refs('id'), new Aggregators(sum(ref('id')))),
                flow_context(
                    config_builder()
                        ->groupBy(hash_group_by()->storage(
                            new PsrRowsStorage(new ArrayCache(), new FloeSerializer(new PhpBackend())),
                        ))
                        ->build(),
                ),
                schema(int_schema('id')),
            ),
        ])->stage);
    }

    public function test_the_walk_after_a_shuffle_stops_at_the_next_processor(): void
    {
        $processor = GroupByContext::processor(
            new GroupBy(refs('id'), new Aggregators(sum(ref('id')))),
            flow_context(),
            schema(int_schema('id')),
        );
        $rename = new RenameColumnTransformer('id_sum', 'total');
        $batching = new BatchingProcessor(new BatchSize(2));
        $spy = new SpyTransformer();
        $prefix = ShuffleScenarios::prefix([$processor, $rename, $batching, $spy]);

        static::assertSame([$rename], type_instance_of(ShuffleLaunch::class)->assert($prefix->stage)->steps->steps);
        static::assertSame(CutReason::processor, $prefix->end);
        static::assertSame($batching, $prefix->from());
        static::assertSame([$batching, $spy], $prefix->rest->steps);
        static::assertSame(2, $prefix->consumed);
    }

    public function test_a_limit_after_a_join_shuffle_is_local_in_wave_two(): void
    {
        $join = ShuffleScenarios::joinStep(JoinType::left);
        $rename = new RenameColumnTransformer('r_r', 'name');
        $limit = new LimitTransformer(2);
        $spy = new SpyTransformer();
        $prefix = ShuffleScenarios::prefix([$join, $rename, $limit, $spy]);
        $stage = type_instance_of(ShuffleLaunch::class)->assert($prefix->stage);

        static::assertSame([$rename], $stage->steps->steps);
        static::assertSame($limit, $stage->localLimit);
        static::assertSame([$rename, $limit], $stage->shipped());
        static::assertNull($prefix->localLimit);
        static::assertSame(CutReason::limit, $prefix->end);
        static::assertSame($limit, $prefix->from());
        static::assertSame([$limit, $spy], $prefix->rest->steps);
        static::assertSame(2, $prefix->consumed);
    }

    public function test_consumed_counts_every_pipeline_the_launch_runs(): void
    {
        $processor = GroupByContext::processor(
            new GroupBy(refs('id'), new Aggregators(sum(ref('id')))),
            flow_context(),
            schema(int_schema('id')),
        );
        $rename = new RenameColumnTransformer('id_sum', 'total');
        $prefix = ShuffleScenarios::countingPrefix([$processor, $rename]);

        static::assertSame(2, $prefix->consumed);
        static::assertSame([$rename], type_instance_of(ShuffleLaunch::class)->assert($prefix->stage)->steps->steps);
        static::assertSame(CutReason::end, $prefix->end);
        static::assertFalse($prefix->parentReadsColumns);
        static::assertSame(1, ShuffleScenarios::countingPrefix([])->consumed);
    }

    public function test_a_custom_error_handler_ships_nothing(): void
    {
        $filter = new ScalarFunctionFilterTransformer(ref('id')->greaterThan(lit(2)));
        $prefix = type_instance_of(LaunchCut::class)->assert(LaunchCut::of(
            PipelinesMother::plan([$filter]),
            flow_context()->withErrorHandler(new RecordingErrorHandler()),
        ));

        static::assertSame([], $prefix->steps->steps);
        static::assertSame(CutReason::context, $prefix->end);
        static::assertSame($filter, $prefix->from());
        static::assertSame([$filter], $prefix->rest->steps);
    }

    public function test_a_custom_error_handler_resumes_the_parent_at_the_first_step_before_the_breaker(): void
    {
        $filter = new ScalarFunctionFilterTransformer(ref('id')->greaterThan(lit(2)));
        $processor = GroupByContext::processor(
            new GroupBy(refs('id'), new Aggregators(sum(ref('id')))),
            flow_context(),
            schema(int_schema('id')),
        );

        static::assertSame(
            $filter,
            type_instance_of(LaunchCut::class)
                ->assert(LaunchCut::of(
                    PipelinesMother::plan([$filter, $processor]),
                    flow_context()->withErrorHandler(new RecordingErrorHandler()),
                ))
                ->from(),
        );
    }

    /**
     * @return Generator<string, array{Reader, Criteria, list<Processor|Transformer>, null|CutReason}>
     */
    public static function corrupted_record_reads(): Generator
    {
        $orders = static fn(?Loader $rejects): Reader => from_floe(path('/tmp/flow-parallel/orders.floe'))
            ->withSchema(schema(int_schema('id')))
            ->reader()
            ->withCorruptedRecords($rejects);
        $parts = to_floe(path('/tmp/flow-parallel/rejects/{part}.floe'));

        yield 'refused' => [$orders(null), new Criteria(), [], null];
        yield 'routed into {part}' => [$orders($parts), new Criteria(), [], null];
        yield 'routed into one file' => [
            $orders(to_floe(path('/tmp/flow-parallel/rejects.floe'))),
            new Criteria(),
            [],
            CutReason::single,
        ];
        yield 'routed into an undescribable loader' => [
            $orders(new SpyLoader()),
            new Criteria(),
            [],
            CutReason::undescribable,
        ];
        yield 'routed under a pushed limit' => [$orders($parts), new Criteria(5), [], CutReason::loader];
        yield 'routed under a limit step' => [
            $orders($parts),
            new Criteria(),
            [new LimitTransformer(5)],
            CutReason::loader,
        ];
        yield 'routed under a limit past a streaming processor' => [
            $orders($parts),
            new Criteria(),
            [new BatchingProcessor(new BatchSize(2)), new LimitTransformer(5)],
            CutReason::loader,
        ];
        yield 'a reader that never routes' => [PipelinesMother::source()->reader(), new Criteria(), [], null];
    }

    /**
     * @param list<Processor|Transformer> $steps
     */
    #[DataProvider('corrupted_record_reads')]
    public function test_a_reject_loader_keeps_a_read_in_this_process_only_when_a_task_cannot_route_as_serial(
        Reader $reader,
        Criteria $criteria,
        array $steps,
        ?CutReason $expected,
    ): void {
        static::assertSame($expected, LaunchCut::rejects($reader, $criteria, PipelinesMother::plan($steps)));
    }

    public function test_a_loader_step_and_a_reject_loader_stay_by_one_rule(): void
    {
        static::assertNull(LaunchCut::stays(to_floe(path('/tmp/flow-parallel/out/{part}.floe'))));
        static::assertSame(CutReason::single, LaunchCut::stays(to_floe(path('/tmp/flow-parallel/out.floe'))));
        static::assertSame(CutReason::undescribable, LaunchCut::stays(new SpyLoader()));
    }
}
