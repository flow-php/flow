<?php

declare(strict_types=1);

namespace Flow\ETL\Tests\Unit\Runtime\Shuffle;

use Flow\ETL\Foundation\Describe\Rebuild;
use Flow\ETL\Foundation\Exception\InvalidArgumentException;
use Flow\ETL\Kernels\Sort\Bounds;
use Flow\ETL\Kernels\Sort\ExternalSortConfig;
use Flow\ETL\Runtime\Shuffle\BucketNames;
use Flow\ETL\Runtime\Shuffle\RangeRouting;
use Flow\ETL\Runtime\Task\SortedRun;
use Flow\ETL\Runtime\Worker\WorkerContext;
use Flow\ETL\Storage\BucketingConfig;
use Flow\ETL\Tests\Context\RowsStorageContext;
use Flow\ETL\Tests\Context\ScratchBuckets;
use Flow\ETL\Tests\Context\ShuffleScenarios;
use Flow\ETL\Tests\FlowTestCase;
use Flow\ETL\Values\Memory\Unit;

use function array_column;
use function array_keys;
use function Flow\ETL\DSL\flow_context;
use function Flow\ETL\DSL\ref;
use function Flow\ETL\DSL\refs;
use function range;

final class RangeRoutingTest extends FlowTestCase
{
    public ScratchBuckets $scratch;

    protected function setUp(): void
    {
        $this->scratch = ScratchBuckets::create('range-routing', 4);
    }

    protected function tearDown(): void
    {
        $this->scratch->remove();
    }

    public function test_output_writes_one_sorted_run_sampled_for_the_partitions(): void
    {
        static::assertEquals(
            new SortedRun(refs(ref('id')), 'range-r', Bounds::sampleSize(4, 2), 1),
            new RangeRouting([ref('id')->desc()])->output(new BucketNames('r'), 4, 2, 1),
        );
    }

    public function test_inputs_cut_the_runs_on_their_samples_write_the_bounds_and_remove_the_samples(): void
    {
        $storage = $this->scratch->storage;
        $routing = new RangeRouting([ref('id')->asc()]);
        $ranges = $routing->inputs(
            [[
                1 => ShuffleScenarios::sortedRun($routing, $storage, 1, [2, 4, 6, 8, 10, 12]),
                0 => ShuffleScenarios::sortedRun($routing, $storage, 0, [1, 3, 5, 7, 9, 11]),
            ]],
            2,
            new BucketNames('r'),
            $storage,
            flow_context(),
        );

        static::assertCount(2, $ranges);
        static::assertCount(1, RowsStorageContext::rows($storage->get('range-r-bounds')));
        static::assertSame([], RowsStorageContext::rows($storage->get('range-r-0-sample')));
        static::assertSame([], RowsStorageContext::rows($storage->get('range-r-1-sample')));
        static::assertSame(
            range(1, 12),
            [
                ...array_column(
                    RowsStorageContext::rows($ranges[0]->rows($storage, flow_context(), WorkerContext::readOnly())),
                    'id',
                ),
                ...array_column(
                    RowsStorageContext::rows($ranges[1]->rows($storage, flow_context(), WorkerContext::readOnly())),
                    'id',
                ),
            ],
        );
    }

    public function test_a_description_without_an_order_does_not_rebuild(): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessageIsOrContains('A range routing needs an order');

        RangeRouting::fromDescription(['order' => []], new Rebuild());
    }

    public function test_a_rebuilt_order_is_a_list(): void
    {
        static::assertSame(
            [0],
            array_keys(RangeRouting::fromDescription(['order' => [
                3 => ref('id')->asc()->describe()?->normalize(),
            ]], new Rebuild())->order),
        );
    }

    public function test_inputs_weigh_each_sample_by_the_rows_of_its_run(): void
    {
        $storage = $this->scratch->storage;
        $routing = new RangeRouting([ref('id')->asc()]);
        $ranges = $routing->inputs(
            [[
                0 => ShuffleScenarios::sortedRun($routing, $storage, 0, [1, 2]),
                1 => ShuffleScenarios::sortedRun($routing, $storage, 1, [3, 4, 5, 6, 7, 8, 9, 10]),
            ]],
            2,
            new BucketNames('r'),
            $storage,
            flow_context(),
        );

        static::assertSame(
            [1, 2, 3, 4],
            array_column(
                RowsStorageContext::rows($ranges[0]->rows($storage, flow_context(), WorkerContext::readOnly())),
                'id',
            ),
        );
    }

    public function test_inputs_without_a_second_partition_write_no_bounds(): void
    {
        $storage = $this->scratch->storage;
        $routing = new RangeRouting([ref('id')->asc()]);
        $ranges = $routing->inputs(
            [[
                0 => ShuffleScenarios::sortedRun($routing, $storage, 0, [1, 3]),
                1 => ShuffleScenarios::sortedRun($routing, $storage, 1, [2]),
            ]],
            1,
            new BucketNames('r'),
            $storage,
            flow_context(),
        );

        static::assertCount(1, $ranges);
        static::assertSame(
            [1, 2, 3],
            array_column(
                RowsStorageContext::rows($ranges[0]->rows($storage, flow_context(), WorkerContext::readOnly())),
                'id',
            ),
        );
        static::assertSame([], RowsStorageContext::rows($storage->get('range-r-bounds')));
    }

    public function test_the_sort_configuration_survives_describe_and_rebuild(): void
    {
        $sort = new ExternalSortConfig(new BucketingConfig($this->scratch->storage, 2, 4, Unit::fromBytes(1_000)));
        $rebuilt = new Rebuild()->of(
            new RangeRouting([ref('id')->asc()], $sort)->describe()?->normalize(),
            RangeRouting::class,
        );

        static::assertSame($sort->describe()?->normalize(), $rebuilt->sort?->describe()?->normalize());
        static::assertNull(new Rebuild()->of(
            new RangeRouting([ref('id')->asc()])->describe()?->normalize(),
            RangeRouting::class,
        )->sort);
    }

    public function test_inputs_pass_the_sort_configuration_on_to_every_range(): void
    {
        $storage = $this->scratch->storage;
        $sort = new ExternalSortConfig(new BucketingConfig($storage, 2, 4, Unit::fromBytes(1_000)));
        $routing = new RangeRouting([ref('id')->asc()], $sort);
        $ranges = $routing->inputs(
            [[
                0 => ShuffleScenarios::sortedRun($routing, $storage, 0, [1, 3, 5, 7, 9, 11]),
                1 => ShuffleScenarios::sortedRun($routing, $storage, 1, [2, 4, 6, 8, 10, 12]),
            ]],
            2,
            new BucketNames('r'),
            $storage,
            flow_context(),
        );

        static::assertCount(2, $ranges);

        foreach ($ranges as $range) {
            static::assertSame(
                $sort->describe()?->normalize(),
                $range->describe()?->normalize()['data']['sort'] ?? null,
            );
        }
    }

    public function test_it_routes_into_wave_two_and_leaves_its_bounds_to_remove(): void
    {
        $names = new BucketNames('r');

        static::assertFalse(new RangeRouting([ref('id')->desc()])->handsBack());
        static::assertSame([$names->bounds()], new RangeRouting([ref('id')->desc()])->bucketsToRemove($names));
    }
}
