<?php

declare(strict_types=1);

namespace Flow\ETL\Tests\Unit\Runtime\Task;

use Flow\ETL\Foundation\Describe\Rebuild;
use Flow\ETL\Foundation\Exception\InvalidArgumentException;
use Flow\ETL\Kernels\Sort\RunIndex;
use Flow\ETL\Runtime\Task\SortedRun;
use Flow\ETL\Runtime\Task\SortedRunIndex;
use Flow\ETL\Runtime\Task\TaskCounts;
use Flow\ETL\Storage\MemoryRowsStorage;
use Flow\ETL\Tests\Context\DescribeRoundTrip;
use Flow\ETL\Tests\Context\GroupByContext;
use Flow\ETL\Tests\Context\RowsStorageContext;
use Flow\ETL\Tests\Context\ScratchBuckets;
use Flow\ETL\Values\Column\PhpBackend;
use Flow\Types\Exception\InvalidTypeException;
use Generator;
use PHPUnit\Framework\TestCase;

use function array_column;
use function array_map;
use function Flow\ETL\DSL\array_to_rows;
use function Flow\ETL\DSL\int_schema;
use function Flow\ETL\DSL\ref;
use function Flow\ETL\DSL\refs;
use function Flow\ETL\DSL\schema;
use function Flow\ETL\DSL\str_schema;
use function range;

final class SortedRunTest extends TestCase
{
    public ScratchBuckets $scratch;

    protected function setUp(): void
    {
        $this->scratch = ScratchBuckets::create('sorted-run', 7);
    }

    protected function tearDown(): void
    {
        $this->scratch->remove();
    }

    public function test_writes_the_run_its_index_and_its_sample(): void
    {
        $output = new SortedRun(refs(ref('k')), 'range-r', 4, 2);
        $result = SortedRunIndex::fromArray($output->write(
            GroupByContext::batches(...array_to_rows(
                array_map(static fn(int $k): array => ['k' => $k, 'v' => 'v' . $k], range(1, 20)),
                schema(int_schema('k'), str_schema('v')),
            )->chunks(5)),
            $this->scratch->storage,
            new PhpBackend(),
        ));

        static::assertSame('range-r-2', $result->run->run);
        static::assertSame([0], $result->run->sections);
        static::assertSame(20, $result->run->rows);
        static::assertGreaterThan(0, $result->sampled);
        static::assertSame(['range-r-2', 'range-r-2-index', 'range-r-2-sample'], $output->ids());
        static::assertSame(
            range(1, 20),
            array_column(RowsStorageContext::rows($this->scratch->storage->get('range-r-2')), 'k'),
        );
        static::assertSame([['k' => 1]], RowsStorageContext::rows($this->scratch->storage->get('range-r-2-index')));
        static::assertSame(
            ['k'],
            RowsStorageContext::rows($this->scratch->storage->get('range-r-2-sample')) === []
                ? []
                : array_keys(RowsStorageContext::rows($this->scratch->storage->get('range-r-2-sample'))[0]),
        );
        static::assertSame(
            $result->sampled,
            count(RowsStorageContext::rows($this->scratch->storage->get('range-r-2-sample'))),
        );
    }

    public function test_index_rows_are_the_first_key_of_each_section(): void
    {
        $result = SortedRunIndex::fromArray(new SortedRun(refs(ref('k')), 'range-r', 3)->write(
            (static function (): Generator {
                foreach (range(0, 249) as $i) {
                    yield array_to_rows(
                        array_map(static fn(int $k): array => ['k' => $k + ($i * 1000)], range(1, 1000)),
                        schema(int_schema('k')),
                    );
                }
            })(),
            $this->scratch->storage,
            new PhpBackend(),
        ));

        static::assertSame([0, 100_000, 200_000], $result->run->sections);
        static::assertSame(
            [1, 100_001, 200_001],
            array_column(RowsStorageContext::rows($this->scratch->storage->get('range-r-0-index')), 'k'),
        );
    }

    public function test_an_empty_run_has_no_section_and_no_sample(): void
    {
        $result = SortedRunIndex::fromArray(new SortedRun(refs(ref('k')), 'range-r', 3)->write(
            GroupByContext::batches(),
            $this->scratch->storage,
            new PhpBackend(),
        ));

        static::assertSame(0, $result->run->rows);
        static::assertSame([], $result->run->sections);
        static::assertSame(0, $result->sampled);
        static::assertSame([], RowsStorageContext::rows($this->scratch->storage->get('range-r-0-sample')));
    }

    public function test_a_memory_storage_is_refused(): void
    {
        $this->expectException(InvalidArgumentException::class);

        new SortedRun(refs(ref('k')), 'range-r', 3)->write(
            GroupByContext::batches(),
            new MemoryRowsStorage(),
            new PhpBackend(),
        );
    }

    public function test_collect_hands_nothing_back(): void
    {
        $collected = new SortedRun(refs(ref('k')), 'range-r', 3)->collect(
            new SortedRunIndex(new RunIndex('range-r-0', [0], 10), 4)->normalize(),
            new TaskCounts(10, true, 10, false),
            new MemoryRowsStorage(),
            new PhpBackend(),
            null,
        );

        static::assertSame([], RowsStorageContext::rows($collected));
        static::assertFalse($collected->getReturn());
    }

    public function test_describe_round_trips(): void
    {
        $output = new SortedRun(refs(ref('k'), ref('v')), 'range-r', 300, 4);

        static::assertSame($output->ids(), DescribeRoundTrip::rebuilt($output)->ids());
    }

    public function test_a_description_without_a_sample_rebuilds_a_sample_of_one(): void
    {
        $description = new SortedRun(refs(ref('k')), 'range-r', 300)->describe()?->normalize();

        static::assertIsArray($description);

        $description['data']['sample'] = 0;

        static::assertEquals(
            new SortedRun(refs(ref('k')), 'range-r', 1),
            new Rebuild()->of($description, SortedRun::class),
        );
    }

    public function test_a_description_without_a_namespace_is_refused(): void
    {
        $description = new SortedRun(refs(ref('k')), 'range-r', 300)->describe()?->normalize();

        static::assertIsArray($description);

        $description['data']['namespace'] = '';

        $this->expectException(InvalidTypeException::class);

        new Rebuild()->of($description, SortedRun::class);
    }
}
