<?php

declare(strict_types=1);

namespace Flow\ETL\Tests\Unit\Runtime\Task;

use Flow\ETL\Foundation\Clock\FakeClock;
use Flow\ETL\Foundation\Describe\Rebuild;
use Flow\ETL\Foundation\Exception\InvalidArgumentException;
use Flow\ETL\Foundation\VoidProgress;
use Flow\ETL\IO\Extractor\Signal;
use Flow\ETL\Kernels\Sort\ExternalSort;
use Flow\ETL\Kernels\Sort\ExternalSortConfig;
use Flow\ETL\Kernels\Sort\RunIndex;
use Flow\ETL\Planning\Physical\PipelineSteps;
use Flow\ETL\Runtime\Task\HandBack;
use Flow\ETL\Runtime\Task\PipelineTask;
use Flow\ETL\Runtime\Task\RangeInputs;
use Flow\ETL\Runtime\Task\SortedRun;
use Flow\ETL\Runtime\Task\SortedRunIndex;
use Flow\ETL\Runtime\Worker\ExchangeHeartbeat;
use Flow\ETL\Runtime\Worker\WorkerContext;
use Flow\ETL\Storage\BucketingConfig;
use Flow\ETL\Storage\MemoryRowsStorage;
use Flow\ETL\Tests\Context\GroupByContext;
use Flow\ETL\Tests\Context\RowsStorageContext;
use Flow\ETL\Tests\Context\ScratchBuckets;
use Flow\ETL\Tests\Context\WrittenFiles;
use Flow\ETL\Tests\Double\DescribedSpyStorage;
use Flow\ETL\Tests\Double\MemoryExchange;
use Flow\ETL\Tests\Mother\RowsMother;
use Flow\ETL\Values\Column\PhpBackend;
use Flow\ETL\Values\Memory\Unit;
use Generator;
use LogicException;
use PHPUnit\Framework\TestCase;

use function array_column;
use function array_filter;
use function array_keys;
use function array_map;
use function file_put_contents;
use function filesize;
use function Flow\ETL\DSL\array_to_rows;
use function Flow\ETL\DSL\config_builder;
use function Flow\ETL\DSL\flow_context;
use function Flow\ETL\DSL\int_schema;
use function Flow\ETL\DSL\ref;
use function Flow\ETL\DSL\refs;
use function Flow\ETL\DSL\schema;
use function iterator_to_array;
use function max;
use function range;
use function str_repeat;
use function str_starts_with;

final class RangeInputsTest extends TestCase
{
    public ScratchBuckets $scratch;

    protected function setUp(): void
    {
        $this->scratch = ScratchBuckets::create('range-inputs', 4);
    }

    protected function tearDown(): void
    {
        $this->scratch->remove();
    }

    /**
     * @param list<int> $keys
     */
    public function sortedRun(int $split, array $keys): RunIndex
    {
        return SortedRunIndex::fromArray(new SortedRun(refs(ref('k')), 'range-r', 3, $split)->write(
            GroupByContext::batches(...array_to_rows(array_map(static fn(int $k): array => [
                'k' => $k,
            ], $keys), schema(int_schema('k')))->chunks(4)),
            $this->scratch->storage,
            new PhpBackend(),
        ))->run;
    }

    public function test_every_run_is_trimmed_to_the_range(): void
    {
        $runs = [$this->sortedRun(0, [1, 3, 5, 7, 9, 11]), $this->sortedRun(1, [2, 4, 6, 8, 10, 12])];
        $this->scratch->storage->append('range-r-bounds', array_to_rows([
            ['k' => 4],
            ['k' => 9],
        ], schema(int_schema('k'))));
        $this->scratch->storage->close('range-r-bounds');

        $ranges = array_map(
            fn(int $range): array => array_map(
                static fn(Generator $stream): array => array_column(RowsStorageContext::rows($stream), 'k'),
                new RangeInputs([ref('k')->asc()], $runs, 'range-r-bounds', max(0, $range), 3)->streams(
                    $this->scratch->storage,
                    flow_context(),
                ),
            ),
            range(0, 2),
        );

        static::assertSame([[1, 3], [2]], $ranges[0]);
        static::assertSame([[5, 7], [4, 6, 8]], $ranges[1]);
        static::assertSame([[9, 11], [10, 12]], $ranges[2]);
        static::assertSame([], new RangeInputs([ref('k')->asc()], $runs, 'range-r-bounds', 1, 3)->ids());
    }

    public function test_rows_merge_every_run_of_the_range_in_order(): void
    {
        $runs = [$this->sortedRun(0, [1, 3, 5, 7, 9, 11]), $this->sortedRun(1, [2, 4, 6, 8, 10, 12])];
        $this->scratch->storage->append('range-r-bounds', array_to_rows([
            ['k' => 4],
            ['k' => 9],
        ], schema(int_schema('k'))));
        $this->scratch->storage->close('range-r-bounds');

        static::assertSame(
            [4, 5, 6, 7, 8],
            array_column(
                RowsStorageContext::rows(new RangeInputs([ref('k')->asc()], $runs, 'range-r-bounds', 1, 3)->rows(
                    $this->scratch->storage,
                    flow_context(),
                    WorkerContext::readOnly(),
                )),
                'k',
            ),
        );
    }

    public function test_a_stop_ends_the_merge(): void
    {
        $rows = new RangeInputs(
            [ref('k')->asc()],
            [$this->sortedRun(0, range(1, 10)), $this->sortedRun(1, range(11, 20))],
            'range-r-bounds',
            0,
            1,
        )->rows($this->scratch->storage, flow_context(), WorkerContext::readOnly());

        $rows->current();
        $rows->send(Signal::STOP);

        static::assertFalse($rows->valid());
        static::assertNull($rows->getReturn());
    }

    public function test_a_stopped_range_reads_no_further_block_of_its_runs(): void
    {
        $this->scratch->remove();
        $this->scratch = ScratchBuckets::create('range-inputs-stop', ExternalSort::MERGE_CURSOR_ROWS);
        $runs = array_map(
            fn(int $split): RunIndex => SortedRunIndex::fromArray(new SortedRun(
                refs(ref('id')),
                'range-r',
                3,
                $split,
            )->write(
                GroupByContext::batches(...RowsMother::sequentialIds(3 * ExternalSort::MERGE_CURSOR_ROWS)->chunks(
                    ExternalSort::MERGE_CURSOR_ROWS,
                )),
                $this->scratch->storage,
                new PhpBackend(),
            ))->run,
            [0, 1],
        );
        $rows = new RangeInputs([ref('id')->asc()], $runs, 'range-r-bounds', 0, 1)->rows(
            $this->scratch->storage,
            flow_context(),
            WorkerContext::readOnly(),
        );
        $rows->current();

        // a read past the merge's first batch now fails to decode
        foreach (WrittenFiles::under($this->scratch->root) as $file) {
            $path = $this->scratch->root->path() . '/' . $file;
            file_put_contents($path, str_repeat("\xFF", filesize($path) ?: 0));
        }

        $rows->send(Signal::STOP);

        static::assertFalse($rows->valid());
        static::assertNull($rows->getReturn());
    }

    public function test_a_range_is_read_only_from_filesystem_buckets(): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessageIsOrContains('A range is read from FilesystemBuckets, given: '
        . MemoryRowsStorage::class);

        iterator_to_array(new RangeInputs([ref('k')->asc()], [], 'range-r-bounds', 0, 1)->rows(
            new MemoryRowsStorage(),
            flow_context(),
            WorkerContext::readOnly(),
        ));
    }

    public function test_one_range_without_bounds_reads_every_run_whole(): void
    {
        static::assertSame(
            [[1, 3], [2]],
            array_map(
                static fn(Generator $stream): array => array_column(RowsStorageContext::rows($stream), 'k'),
                new RangeInputs(
                    [ref('k')->asc()],
                    [$this->sortedRun(0, [1, 3]), $this->sortedRun(1, [2])],
                    'range-r-bounds',
                    0,
                    1,
                )->streams($this->scratch->storage, flow_context()),
            ),
        );
    }

    public function test_the_sort_configuration_survives_describe_and_rebuild(): void
    {
        $sort = new ExternalSortConfig(new BucketingConfig($this->scratch->storage, 2, 4, Unit::fromBytes(1_000)));
        $rebuilt = new Rebuild()->of(
            new RangeInputs([ref('k')->asc()], [], 'range-r-bounds', 0, 1, $sort)->describe()?->normalize(),
            RangeInputs::class,
        );

        static::assertSame($sort->describe()?->normalize(), $rebuilt->describe()?->normalize()['data']['sort'] ?? null);
    }

    public function test_a_range_without_a_sort_configuration_describes_none(): void
    {
        $data = new RangeInputs([ref('k')->asc()], [], 'range-r-bounds', 0, 1)->describe()?->normalize()['data'] ?? [];

        static::assertArrayHasKey('sort', $data);
        static::assertNull($data['sort']);
    }

    public function test_a_range_with_a_sort_configuration_merges_within_its_limit(): void
    {
        $runs = array_map(fn(int $split): RunIndex => $this->sortedRun($split, range($split, 39, 5)), range(0, 4));
        $merge = DescribedSpyStorage::over($this->scratch->root, 4);
        // 1 byte holds no frame of any run, so the runs are merged in groups first
        $sort = new ExternalSortConfig(new BucketingConfig($this->scratch->storage, 2, 4, Unit::fromBytes(1)), $merge);

        $unlimited = array_column(
            RowsStorageContext::rows(new RangeInputs([ref('k')->asc()], $runs, 'range-r-bounds', 0, 1)->rows(
                $this->scratch->storage,
                flow_context(),
                WorkerContext::readOnly(),
            )),
            'k',
        );
        $limited = array_column(
            RowsStorageContext::rows(new RangeInputs([ref('k')->asc()], $runs, 'range-r-bounds', 0, 1, $sort)->rows(
                $this->scratch->storage,
                flow_context(),
                WorkerContext::readOnly(),
            )),
            'k',
        );

        static::assertSame(range(0, 39), $unlimited);
        static::assertSame($unlimited, $limited);
        static::assertNotSame(
            [],
            array_filter(array_keys($merge->appended), static fn(string $key): bool => str_starts_with(
                $key,
                'sort-merge-',
            )),
        );
    }

    public function test_a_wave_two_task_that_merges_a_range_reports_progress_while_it_works(): void
    {
        $runs = [$this->sortedRun(0, [1, 3, 5, 7, 9, 11]), $this->sortedRun(1, [2, 4, 6, 8, 10, 12])];
        $clock = new FakeClock();
        $exchange = new MemoryExchange();
        $config = config_builder()
            ->clock($clock)
            ->heartbeatToParent(new ExchangeHeartbeat($exchange, 7), everySeconds: 0.25)
            ->build();
        $worker = $config->heartbeat() ?? throw new LogicException('a heartbeat is configured');
        $worker->beatNow();
        $before = ExchangeHeartbeat::decoded($exchange->reports()[7] ?? '')['progressed_at'] ?? null;
        // the merge counts nothing: only the task itself can say that it works
        $clock->modify('+10 seconds');

        new PipelineTask(
            new RangeInputs([ref('k')->asc()], $runs, 'range-r-bounds', 0, 1),
            new PipelineSteps([]),
            new HandBack('range-r-out'),
            $this->scratch->storage,
            new VoidProgress(),
        )->handle(flow_context($config), WorkerContext::readOnly());
        $worker->beatNow();

        static::assertSame(0.0, $before);
        static::assertSame(10.0, ExchangeHeartbeat::decoded($exchange->reports()[7] ?? '')['progressed_at'] ?? null);
    }
}
