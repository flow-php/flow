<?php

declare(strict_types=1);

namespace Flow\ETL\Tests\Unit\Runtime\Task;

use Flow\ETL\Foundation\Describe\Rebuild;
use Flow\ETL\Foundation\Exception\InvalidArgumentException;
use Flow\ETL\Foundation\Hash\HashAlgorithm;
use Flow\ETL\IO\Extractor\Signal;
use Flow\ETL\Runtime\Executor\PartitionedOutputHasher;
use Flow\ETL\Runtime\Executor\RunCounts;
use Flow\ETL\Runtime\Executor\WholeOutputHasher;
use Flow\ETL\Runtime\Task\DigestedCount;
use Flow\ETL\Runtime\Task\TaskCounts;
use Flow\ETL\Storage\MemoryRowsStorage;
use Flow\ETL\Tests\Context\GroupByContext;
use Flow\ETL\Values\Column\PhpBackend;
use Flow\ETL\Values\Rows;
use Flow\ETL\Values\Schema;
use PHPUnit\Framework\TestCase;

use function Flow\ETL\DSL\array_to_rows;
use function Flow\ETL\DSL\float_schema;
use function Flow\ETL\DSL\int_schema;
use function Flow\ETL\DSL\ref;
use function Flow\ETL\DSL\refs;
use function Flow\ETL\DSL\schema;
use function Flow\ETL\DSL\str_schema;
use function iterator_to_array;

final class DigestedCountTest extends TestCase
{
    public function test_write_answers_the_partitions_of_every_batch(): void
    {
        $first = array_to_rows(
            [['id' => 1, 'country' => 'PL'], ['id' => 2, 'country' => 'DE']],
            schema(int_schema('id'), str_schema('country')),
        );
        $second = array_to_rows([['id' => 3, 'country' => 'PL']], schema(int_schema('id'), str_schema('country')));
        $expected = new PartitionedOutputHasher(refs(ref('country')), HashAlgorithm::xxh128);
        $expected->add($first, new PhpBackend());
        $expected->add($second, new PhpBackend());

        $written = new DigestedCount(new PartitionedOutputHasher(refs(ref('country')), HashAlgorithm::xxh128))->write(
            GroupByContext::batches($first, $second),
            new MemoryRowsStorage(),
            new PhpBackend(),
        );

        static::assertSame($expected->hash()->normalize(), $written);
        static::assertCount(2, $written['partitions']);
    }

    public function test_write_answers_the_whole_hash_of_every_batch(): void
    {
        $first = array_to_rows([['id' => 1], ['id' => 2]], schema(int_schema('id')));
        $second = array_to_rows([['id' => 3]], schema(int_schema('id')));
        $expected = new WholeOutputHasher(HashAlgorithm::xxh128);
        $expected->add($first, new PhpBackend());
        $expected->add($second, new PhpBackend());

        static::assertSame($expected->hash()->normalize(), new DigestedCount(
            new WholeOutputHasher(HashAlgorithm::xxh128),
        )->write(GroupByContext::batches($first, $second), new MemoryRowsStorage(), new PhpBackend()));
    }

    public function test_a_row_without_columns_hashes_like_a_row_whose_columns_are_all_null(): void
    {
        $nulls = new DigestedCount(new WholeOutputHasher(HashAlgorithm::xxh128))->write(
            GroupByContext::batches(array_to_rows([
                ['name' => null],
                ['name' => null],
                ['name' => null],
            ], schema(str_schema('name', nullable: true)))),
            new MemoryRowsStorage(),
            new PhpBackend(),
        );

        static::assertSame($nulls, new DigestedCount(new WholeOutputHasher(HashAlgorithm::xxh128))->write(
            GroupByContext::batches(Rows::fromColumns(new Schema(), [], 3)),
            new MemoryRowsStorage(),
            new PhpBackend(),
        ));
        static::assertNotSame(new WholeOutputHasher(HashAlgorithm::xxh128)->hash()->normalize(), $nulls);
    }

    public function test_write_without_rows_answers_the_empty_hash(): void
    {
        static::assertSame(
            new WholeOutputHasher(HashAlgorithm::xxh128)->hash()->normalize(),
            new DigestedCount(new WholeOutputHasher(HashAlgorithm::xxh128))->write(
                GroupByContext::batches(),
                new MemoryRowsStorage(),
                new PhpBackend(),
            ),
        );
    }

    public function test_write_refuses_a_partition_column_the_output_lacks(): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessageIsOrContains(
            'analyze()->withDatasetHash() groups by "country", but a batch has no column "country". Name only columns that every row of the output has.',
        );

        new DigestedCount(new PartitionedOutputHasher(refs(ref('country')), HashAlgorithm::xxh128))->write(
            GroupByContext::batches(array_to_rows([['id' => 1]], schema(int_schema('id')))),
            new MemoryRowsStorage(),
            new PhpBackend(),
        );
    }

    public function test_write_refuses_a_float_partition_column(): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessageIsOrContains(
            'analyze()->withDatasetHash() cannot group by the float column "price": 0.0 and -0.0 are one value but two partition names. Cast it to a decimal string or an integer first.',
        );

        new DigestedCount(new PartitionedOutputHasher(refs(ref('price')), HashAlgorithm::xxh128))->write(
            GroupByContext::batches(array_to_rows([['price' => 1.5]], schema(float_schema('price')))),
            new MemoryRowsStorage(),
            new PhpBackend(),
        );
    }

    public function test_collect_gives_the_partitions_and_their_rows_to_the_run(): void
    {
        $rows = array_to_rows(
            [['id' => 1, 'country' => 'PL'], ['id' => 2, 'country' => 'DE'], ['id' => 3, 'country' => 'PL']],
            schema(int_schema('id'), str_schema('country')),
        );
        $expected = new PartitionedOutputHasher(refs(ref('country')), HashAlgorithm::xxh128);
        $expected->add($rows, new PhpBackend());
        $parent = new RunCounts(new PartitionedOutputHasher(refs(ref('country')), HashAlgorithm::xxh128));

        $collected = new DigestedCount(
            new PartitionedOutputHasher(refs(ref('country')), HashAlgorithm::xxh128),
        )->collect(
            new DigestedCount(new PartitionedOutputHasher(refs(ref('country')), HashAlgorithm::xxh128))->write(
                GroupByContext::batches($rows),
                new MemoryRowsStorage(),
                new PhpBackend(),
            ),
            new TaskCounts(3, true, 3, false),
            new MemoryRowsStorage(),
            new PhpBackend(),
            $parent,
        );

        foreach ($collected as $batch) {
            static::assertSame(3, $batch->count());
            $parent->hashOutput($batch, new PhpBackend());
        }

        static::assertEquals($expected->hash(), $parent->outputHash());
    }

    public function test_collect_yields_the_count_alone(): void
    {
        $collected = new DigestedCount(new WholeOutputHasher(HashAlgorithm::xxh128))->collect(
            new WholeOutputHasher(HashAlgorithm::xxh128)->hash()->normalize(),
            new TaskCounts(3, true, 3, false),
            new MemoryRowsStorage(),
            new PhpBackend(),
            null,
        );

        static::assertSame(3, $collected->current()?->count());
        static::assertSame([], $collected->current()?->schema()->names());
    }

    public function test_collect_without_rows_yields_nothing(): void
    {
        $collected = new DigestedCount(new WholeOutputHasher(HashAlgorithm::xxh128))->collect(
            new WholeOutputHasher(HashAlgorithm::xxh128)->hash()->normalize(),
            new TaskCounts(0, true, 0, false),
            new MemoryRowsStorage(),
            new PhpBackend(),
            null,
        );

        static::assertSame([], iterator_to_array($collected));
        static::assertFalse($collected->getReturn());
    }

    public function test_collect_answers_a_stop(): void
    {
        $collected = new DigestedCount(new WholeOutputHasher(HashAlgorithm::xxh128))->collect(
            new WholeOutputHasher(HashAlgorithm::xxh128)->hash()->normalize(),
            new TaskCounts(1, true, 1, false),
            new MemoryRowsStorage(),
            new PhpBackend(),
            null,
        );

        $collected->current();
        $collected->send(Signal::STOP);

        static::assertTrue($collected->getReturn());
    }

    public function test_describe_round_trips_the_hasher(): void
    {
        $output = new DigestedCount(
            new PartitionedOutputHasher(refs(ref('date'), ref('country')), HashAlgorithm::xxh128),
        );

        static::assertEquals($output, new Rebuild()->of($output->describe()?->normalize(), DigestedCount::class));
        static::assertSame([], $output->ids());
    }
}
