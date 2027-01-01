<?php

declare(strict_types=1);

namespace Flow\ETL\Tests\Unit\Runtime\Task;

use Flow\ETL\Foundation\Describe\Rebuild;
use Flow\ETL\Kernels\Bucketing\HashBucketing;
use Flow\ETL\Runtime\Task\HashPartition;
use Flow\ETL\Runtime\Task\PartitionedRows;
use Flow\ETL\Runtime\Task\TaskCounts;
use Flow\ETL\Storage\MemoryRowsStorage;
use Flow\ETL\Tests\Context\DescribeRoundTrip;
use Flow\ETL\Tests\Context\GroupByContext;
use Flow\ETL\Tests\Context\ReaderRoundTrip;
use Flow\ETL\Tests\Context\RowsStorageContext;
use Flow\ETL\Tests\Double\DescribedSpyStorage;
use Flow\ETL\Values\Column\PhpBackend;
use Flow\Types\Exception\InvalidTypeException;
use PHPUnit\Framework\TestCase;

use function array_keys;
use function array_map;
use function array_sum;
use function count;
use function Flow\ETL\DSL\array_to_rows;
use function Flow\ETL\DSL\int_schema;
use function Flow\ETL\DSL\schema;
use function Flow\ETL\DSL\str_schema;
use function Flow\Filesystem\DSL\native_local_filesystem;
use function Flow\Types\DSL\type_float;
use function Flow\Types\DSL\type_integer;
use function range;

final class HashPartitionTest extends TestCase
{
    public function test_ids_are_deterministic(): void
    {
        static::assertSame(
            ['shuffle-r-0-2-0', 'shuffle-r-0-2-1', 'shuffle-r-0-2-2', 'shuffle-r-0-2-3'],
            new HashPartition(['id'], 'shuffle-r-0', 4, 2)->ids(),
        );
    }

    public function test_rows_per_bucket_are_recorded(): void
    {
        $storage = new MemoryRowsStorage();
        $written = PartitionedRows::fromArray(new HashPartition(['id'], 'shuffle-r-0', 4, 2)->write(
            GroupByContext::batches(array_to_rows(
                array_map(static fn(int $id): array => ['id' => $id], range(1, 40)),
                schema(int_schema('id')),
            )),
            $storage,
            new PhpBackend(),
        ));

        static::assertSame(40, array_sum($written->rows));
        static::assertGreaterThan(1, count($written->rows));

        foreach ($written->rows as $bucket => $count) {
            static::assertCount(
                $count,
                RowsStorageContext::rows($storage->get(HashBucketing::id('shuffle-r-0', '2', $bucket))),
            );
        }
    }

    public function test_collect_hands_nothing_back(): void
    {
        $collected = new HashPartition(['id'], 'shuffle-r-0', 4)->collect(
            new PartitionedRows([0 => 3])->normalize(),
            new TaskCounts(3, true, 3, false),
            new MemoryRowsStorage(),
            new PhpBackend(),
            null,
        );

        static::assertSame([], RowsStorageContext::rows($collected));
        static::assertFalse($collected->getReturn());
    }

    public function test_write_closes_every_bucket(): void
    {
        $root = ReaderRoundTrip::scratch('hash-partition');
        $storage = DescribedSpyStorage::over($root, 7);
        new HashPartition(['id'], 'shuffle-r-0', 2)->write(
            GroupByContext::batches(array_to_rows([
                ['id' => 1],
                ['id' => 2],
                ['id' => 3],
            ], schema(int_schema('id')))),
            $storage,
            new PhpBackend(),
        );

        static::assertSame([], $storage->liveBuckets());

        native_local_filesystem()->rm($root);
    }

    public function test_describe_round_trips(): void
    {
        $output = new HashPartition(['id', 'k'], 'shuffle-r-1', 8, 5);

        static::assertSame($output->ids(), DescribeRoundTrip::rebuilt($output)->ids());
    }

    public function test_join_key_types_round_trip(): void
    {
        $output = new HashPartition(['id'], 'shuffle-r-1', 8, types: [type_float()]);

        static::assertEquals($output->describe(), DescribeRoundTrip::rebuilt($output)->describe());
    }

    public function test_a_key_cast_to_its_join_type_lands_with_its_equal(): void
    {
        $intSide = new MemoryRowsStorage();
        new HashPartition(['id'], 'left', 8, types: [type_integer()])->write(
            GroupByContext::batches(array_to_rows([['id' => 7]], schema(int_schema('id')))),
            $intSide,
            new PhpBackend(),
        );
        $written = PartitionedRows::fromArray(new HashPartition(['id'], 'right', 8, types: [type_integer()])->write(
            GroupByContext::batches(array_to_rows([['id' => '7']], schema(str_schema('id')))),
            new MemoryRowsStorage(),
            new PhpBackend(),
        ));

        foreach (array_keys($written->rows) as $bucket) {
            static::assertCount(1, RowsStorageContext::rows($intSide->get(HashBucketing::id('left', '0', $bucket))));
        }
    }

    public function test_a_description_without_partitions_rebuilds_one_partition(): void
    {
        $description = new HashPartition(['id'], 'shuffle-r-1', 8)->describe()?->normalize();

        static::assertIsArray($description);

        $description['data']['partitions'] = 0;

        static::assertEquals(
            new HashPartition(['id'], 'shuffle-r-1', 1),
            new Rebuild()->of($description, HashPartition::class),
        );
    }

    public function test_a_description_without_a_namespace_is_refused(): void
    {
        $description = new HashPartition(['id'], 'shuffle-r-1', 8)->describe()?->normalize();

        static::assertIsArray($description);

        $description['data']['namespace'] = '';

        $this->expectException(InvalidTypeException::class);

        new Rebuild()->of($description, HashPartition::class);
    }
}
