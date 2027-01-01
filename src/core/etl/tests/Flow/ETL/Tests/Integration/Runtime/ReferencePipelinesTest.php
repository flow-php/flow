<?php

declare(strict_types=1);

namespace Flow\ETL\Tests\Integration\Runtime;

use Flow\ETL\Runtime\Launcher\Launcher;
use Flow\ETL\Tests\Context\CountedWorkers;
use Flow\ETL\Tests\Context\Launchers;
use Flow\ETL\Tests\Context\ReferencePipelines;
use Flow\ETL\Tests\FlowIntegrationTestCase;
use PHPUnit\Framework\Attributes\TestWith;

use function array_column;
use function Flow\ETL\DSL\capacity;
use function Flow\ETL\DSL\process_launcher;
use function var_export;

final class ReferencePipelinesTest extends FlowIntegrationTestCase
{
    public ReferencePipelines $pipelinesContext;

    public CountedWorkers $workersContext;

    protected function setUp(): void
    {
        parent::setUp();
        $this->pipelinesContext = new ReferencePipelines($this->cacheDir->path());
        $this->pipelinesContext->fixtures();
        $this->workersContext = CountedWorkers::in($this->cacheDir->path());
    }

    public function launcher(): Launcher
    {
        return process_launcher(
            capacity(slots: 4, threshold_bytes: 1),
            $this->workersContext->command,
            exchange_root: $this->cacheDir,
        );
    }

    public function assertRanInWorkersWithoutLeftovers(): void
    {
        static::assertNotSame([], $this->workersContext->started());
        static::assertSame([], Launchers::runDirectories($this->cacheDir->path()));
    }

    #[TestWith([false])]
    #[TestWith([true])]
    public function test_join_group_sort_cache_write(bool $hash): void
    {
        $serial = $this->pipelinesContext->joinGroupSortCacheWrite(null, $hash, $this->cacheDir->path() . '/serial');
        $parallel = $this->pipelinesContext->joinGroupSortCacheWrite(
            $this->launcher(),
            $hash,
            $this->cacheDir->path() . '/parallel',
        );

        static::assertCount(4, $serial);
        static::assertSame(array_column($serial->toArray(), 'country'), array_column($parallel->toArray(), 'country'));
        static::assertSame(
            var_export(ReferencePipelines::sorted($serial), true),
            var_export(ReferencePipelines::sorted($parallel), true),
        );
        $this->assertRanInWorkersWithoutLeftovers();
    }

    public function test_read_and_write_parts(): void
    {
        $serial = $this->pipelinesContext->readAndWriteParts(null, $this->cacheDir->path() . '/serial');
        $parallel = $this->pipelinesContext->readAndWriteParts(
            $this->launcher(),
            $this->cacheDir->path() . '/parallel',
        );

        static::assertCount(3 * ReferencePipelines::ROWS_PER_FILE, $serial);
        static::assertEquals($serial->schema(), $parallel->schema());
        static::assertSame(
            var_export(ReferencePipelines::sorted($serial), true),
            var_export(ReferencePipelines::sorted($parallel), true),
        );
        $this->assertRanInWorkersWithoutLeftovers();
    }

    public function test_filtered_limit_count_and_source_statistics(): void
    {
        static::assertSame(
            [20, 3 * ReferencePipelines::ROWS_PER_FILE],
            $this->pipelinesContext->filteredLimitCountAndSourceStatistics(null),
        );
        static::assertSame(
            [20, 3 * ReferencePipelines::ROWS_PER_FILE],
            $this->pipelinesContext->filteredLimitCountAndSourceStatistics($this->launcher()),
        );
        $this->assertRanInWorkersWithoutLeftovers();
    }

    public function test_window_distinct_pivot_write(): void
    {
        $serial = $this->pipelinesContext->windowDistinctPivotWrite(null, $this->cacheDir->path() . '/serial');
        $parallel = $this->pipelinesContext->windowDistinctPivotWrite(
            $this->launcher(),
            $this->cacheDir->path() . '/parallel',
        );

        static::assertCount(8, $serial);
        static::assertSame(
            var_export(ReferencePipelines::sorted($serial), true),
            var_export(ReferencePipelines::sorted($parallel), true),
        );
        $this->assertRanInWorkersWithoutLeftovers();
    }

    public function test_spilling_group_by_and_sort(): void
    {
        $serial = $this->pipelinesContext->spillingGroupByAndSort(null, $this->cacheDir->path() . '/serial');
        $parallel = $this->pipelinesContext->spillingGroupByAndSort(
            $this->launcher(),
            $this->cacheDir->path() . '/parallel',
        );

        static::assertCount(10, $serial);
        static::assertSame(array_column($serial->toArray(), 'qty_sum'), array_column($parallel->toArray(), 'qty_sum'));
        static::assertSame(
            var_export(ReferencePipelines::sorted($serial), true),
            var_export(ReferencePipelines::sorted($parallel), true),
        );
        $this->assertRanInWorkersWithoutLeftovers();
    }

    public function test_partitioned_overwrite_append_and_pruned_read(): void
    {
        $serial = $this->pipelinesContext->partitionedOverwriteAppendAndPrunedRead(
            null,
            $this->cacheDir->path() . '/serial',
        );
        $parallel = $this->pipelinesContext->partitionedOverwriteAppendAndPrunedRead(
            $this->launcher(),
            $this->cacheDir->path() . '/parallel',
        );

        static::assertSame((2 * ReferencePipelines::ROWS_PER_FILE * 3) / 4, $serial[0]);
        static::assertSame(var_export($serial, true), var_export($parallel, true));
        $this->assertRanInWorkersWithoutLeftovers();
    }

    public function test_range_sort_write_and_top_n(): void
    {
        [$serial, $serialTop] = $this->pipelinesContext->rangeSortWriteAndTopN(
            null,
            $this->cacheDir->path() . '/serial',
        );
        [$parallel, $parallelTop] = $this->pipelinesContext->rangeSortWriteAndTopN(
            $this->launcher(),
            $this->cacheDir->path() . '/parallel',
        );

        static::assertCount(3 * ReferencePipelines::ROWS_PER_FILE, $serial);
        static::assertSame(var_export($serial->toArray(), true), var_export($parallel->toArray(), true));
        static::assertCount(5, $serialTop);
        static::assertSame($serialTop, $parallelTop);
        $this->assertRanInWorkersWithoutLeftovers();
    }
}
