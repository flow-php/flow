<?php

declare(strict_types=1);

namespace Flow\ETL\Tests\Unit\Runtime\Executor;

use Flow\ETL\Foundation\Exception\InvalidArgumentException;
use Flow\ETL\Foundation\Hash\HashAlgorithm;
use Flow\ETL\IO\Extractor\Criteria;
use Flow\ETL\IO\Extractor\Signal;
use Flow\ETL\IO\Extractor\Statistics;
use Flow\ETL\Runtime\Executor\PartitionedOutputHasher;
use Flow\ETL\Runtime\Executor\RunCounts;
use Flow\ETL\Runtime\Executor\WholeOutputHasher;
use Flow\ETL\Runtime\Metrics\DatasetHash;
use Flow\ETL\Runtime\Metrics\Hash;
use Flow\ETL\Runtime\Metrics\PartitionHash;
use Flow\ETL\Runtime\Metrics\Processes;
use Flow\ETL\Runtime\Metrics\SourceStatistics;
use Flow\ETL\Tests\Double\CountingExtractor;
use Flow\ETL\Tests\FlowTestCase;
use Flow\ETL\Values\Cardinality;
use Flow\ETL\Values\Column\MultisetDigest;
use Flow\ETL\Values\Column\PhpBackend;
use Flow\ETL\Values\Memory\Unit;
use Flow\ETL\Values\Rows;
use Flow\Filesystem\Partition;
use Flow\Filesystem\Partitions;

use function Flow\ETL\DSL\array_to_rows;
use function Flow\ETL\DSL\flow_context;
use function Flow\ETL\DSL\from_array;
use function Flow\ETL\DSL\int_schema;
use function Flow\ETL\DSL\refs;
use function Flow\ETL\DSL\schema;
use function Flow\ETL\DSL\str_schema;
use function hash;
use function iterator_to_array;
use function unpack;

final class RunCountsTest extends FlowTestCase
{
    public function test_every_batch_passes_through_unchanged_and_is_counted(): void
    {
        $extractor = from_array([['id' => 1], ['id' => 2], ['id' => 3]])->withBatchSize(2);
        $sources = new RunCounts();

        $batches = iterator_to_array(
            $sources->count(
                $extractor,
                FlowTestCase::extracted($extractor, flow_context()->backend(), new Criteria()),
                false,
            ),
            false,
        );

        static::assertEquals(
            iterator_to_array(FlowTestCase::extracted($extractor, flow_context()->backend(), new Criteria()), false),
            $batches,
        );
        static::assertEquals(
            [new SourceStatistics('ArrayExtractor', new Statistics(Cardinality::exact(3)), 3, true)],
            $sources->statistics(),
        );
    }

    public function test_an_empty_one_absorbs_every_read_with_what_its_source_declared(): void
    {
        $extractor = from_array([['id' => 1], ['id' => 2], ['id' => 3]]);
        $attempt = new RunCounts();
        $sources = new RunCounts();
        iterator_to_array($attempt->count(
            $extractor,
            FlowTestCase::extracted($extractor, flow_context()->backend(), new Criteria()),
            false,
        ));

        $sources->absorb($attempt);

        static::assertEquals(
            [new SourceStatistics('ArrayExtractor', new Statistics(Cardinality::exact(3)), 3, true)],
            $sources->statistics(),
        );
    }

    public function test_a_worker_keeps_its_largest_peak_in_the_order_workers_were_first_seen(): void
    {
        $counts = new RunCounts();
        $counts->worker(202, 30);
        $counts->worker(101, 50);
        $counts->worker(202, 40);
        $counts->worker(101, 10);

        static::assertEquals(new Processes(Unit::fromBytes(7), [
            Unit::fromBytes(40),
            Unit::fromBytes(50),
        ]), $counts->processes(Unit::fromBytes(7)));
    }

    public function test_a_run_without_workers_reports_the_parent_only(): void
    {
        static::assertEquals(new Processes(Unit::fromBytes(7), []), new RunCounts()->processes(Unit::fromBytes(7)));
    }

    public function test_absorb_takes_over_the_worker_peaks_with_the_reads(): void
    {
        $extractor = from_array([['id' => 1]]);
        $attempt = new RunCounts();
        $attempt->open($extractor, false)->counted(1);
        $attempt->worker(101, 50);
        $counts = new RunCounts();
        $counts->worker(101, 60);
        $counts->worker(102, 20);

        $counts->absorb($attempt);

        static::assertSame(1, $counts->statistics()[0]->rows);
        static::assertEquals(
            [Unit::fromBytes(60), Unit::fromBytes(20)],
            $counts->processes(Unit::fromBytes(0))->workers,
        );
    }

    public function test_absorb_takes_over_a_worker_it_never_saw(): void
    {
        $attempt = new RunCounts();
        $attempt->worker(103, 30);
        $counts = new RunCounts();

        $counts->absorb($attempt);

        static::assertEquals([Unit::fromBytes(30)], $counts->processes(Unit::fromBytes(0))->workers);
    }

    public function test_a_worker_without_a_peak_reports_zero_bytes(): void
    {
        $counts = new RunCounts();
        $counts->worker(101, 0);

        static::assertEquals([Unit::fromBytes(0)], $counts->processes(Unit::fromBytes(0))->workers);
    }

    public function test_absorb_workers_takes_over_the_worker_peaks_and_no_read(): void
    {
        $extractor = from_array([['id' => 1]]);
        $abandoned = new RunCounts();
        $abandoned->open($extractor, false)->counted(1);
        $abandoned->worker(101, 50);
        $counts = new RunCounts();

        $counts->absorbWorkers($abandoned);

        static::assertSame([], $counts->statistics());
        static::assertEquals([Unit::fromBytes(50)], $counts->processes(Unit::fromBytes(0))->workers);
    }

    public function test_an_absorbed_read_of_a_source_already_counted_adds_its_rows(): void
    {
        $extractor = from_array([['id' => 1], ['id' => 2]]);
        $attempt = new RunCounts();
        $sources = new RunCounts();
        iterator_to_array($sources->count(
            $extractor,
            FlowTestCase::extracted($extractor, flow_context()->backend(), new Criteria()),
            false,
        ));
        iterator_to_array($attempt->count(
            $extractor,
            FlowTestCase::extracted($extractor, flow_context()->backend(), new Criteria()),
            false,
        ));

        $sources->absorb($attempt);

        static::assertCount(1, $sources->statistics());
        static::assertSame(4, $sources->statistics()[0]->rows);
        static::assertTrue($sources->statistics()[0]->complete);
    }

    public function test_an_absorbed_open_or_narrowed_read_leaves_the_source_incomplete(): void
    {
        $open = from_array([['id' => 1]]);
        $narrowed = from_array([['id' => 2]]);
        $attempt = new RunCounts();
        $sources = new RunCounts();
        $attempt->open($open, false)->counted(1);
        iterator_to_array($attempt->count(
            $narrowed,
            FlowTestCase::extracted($narrowed, flow_context()->backend(), new Criteria()),
            true,
        ));

        $sources->absorb($attempt);

        static::assertSame([1, 1], [$sources->statistics()[0]->rows, $sources->statistics()[1]->rows]);
        static::assertSame([false, false], [$sources->statistics()[0]->complete, $sources->statistics()[1]->complete]);
    }

    public function test_a_stop_reaches_the_source_and_ends_the_count(): void
    {
        $extractor = new CountingExtractor(
            schema(int_schema('id')),
            array_to_rows([['id' => 1], ['id' => 2], ['id' => 3]], schema(int_schema('id'))),
        );
        $extractor->withBatchSize(1);
        $sources = new RunCounts();
        $counted = $sources->count(
            $extractor,
            FlowTestCase::extracted($extractor, flow_context()->backend(), new Criteria()),
            false,
        );

        $batch = $counted->current();

        static::assertInstanceOf(Rows::class, $batch);
        static::assertCount(1, $batch);
        $counted->send(Signal::STOP);

        static::assertFalse($counted->valid());
        static::assertSame(1, $extractor->batchesYielded);
        static::assertSame(1, $sources->statistics()[0]->rows);
        static::assertFalse($sources->statistics()[0]->complete);
    }

    public function test_a_narrowed_read_is_not_complete(): void
    {
        $extractor = from_array([['id' => 1], ['id' => 2]]);
        $sources = new RunCounts();

        iterator_to_array($sources->count(
            $extractor,
            FlowTestCase::extracted($extractor, flow_context()->backend(), new Criteria()),
            true,
        ));

        static::assertSame(2, $sources->statistics()[0]->rows);
        static::assertFalse($sources->statistics()[0]->complete);
    }

    public function test_one_narrowed_read_makes_the_source_incomplete(): void
    {
        $extractor = from_array([['id' => 1]]);
        $sources = new RunCounts();

        iterator_to_array($sources->count(
            $extractor,
            FlowTestCase::extracted($extractor, flow_context()->backend(), new Criteria()),
            false,
        ));
        iterator_to_array($sources->count(
            $extractor,
            FlowTestCase::extracted($extractor, flow_context()->backend(), new Criteria()),
            true,
        ));

        static::assertFalse($sources->statistics()[0]->complete);
    }

    public function test_interleaved_reads_of_one_source_add_up(): void
    {
        $extractor = from_array([['id' => 1], ['id' => 2]])->withBatchSize(1);
        $sources = new RunCounts();
        $first = $sources->count(
            $extractor,
            FlowTestCase::extracted($extractor, flow_context()->backend(), new Criteria()),
            false,
        );
        $second = $sources->count(
            $extractor,
            FlowTestCase::extracted($extractor, flow_context()->backend(), new Criteria()),
            false,
        );

        $first->current();
        iterator_to_array($second);
        static::assertFalse($sources->statistics()[0]->complete);

        $first->next();
        $first->next();

        static::assertSame(4, $sources->statistics()[0]->rows);
        static::assertTrue($sources->statistics()[0]->complete);
    }

    public function test_a_source_read_twice_is_listed_once_with_both_counts(): void
    {
        $extractor = from_array([['id' => 1], ['id' => 2]]);
        $sources = new RunCounts();

        iterator_to_array($sources->count(
            $extractor,
            FlowTestCase::extracted($extractor, flow_context()->backend(), new Criteria()),
            false,
        ));
        iterator_to_array($sources->count(
            $extractor,
            FlowTestCase::extracted($extractor, flow_context()->backend(), new Criteria()),
            false,
        ));

        static::assertCount(1, $sources->statistics());
        static::assertSame(4, $sources->statistics()[0]->rows);
    }

    public function test_sources_are_listed_in_the_order_they_were_first_read(): void
    {
        $first = from_array([['id' => 1]]);
        $second = from_array([['id' => 1], ['id' => 2]]);
        $sources = new RunCounts();

        iterator_to_array($sources->count(
            $second,
            FlowTestCase::extracted($second, flow_context()->backend(), new Criteria()),
            false,
        ));
        iterator_to_array($sources->count(
            $first,
            FlowTestCase::extracted($first, flow_context()->backend(), new Criteria()),
            false,
        ));

        static::assertSame([2, 1], [$sources->statistics()[0]->rows, $sources->statistics()[1]->rows]);
    }

    public function test_a_source_that_yields_nothing_is_listed_with_zero_rows(): void
    {
        $extractor = from_array([]);
        $sources = new RunCounts();

        iterator_to_array($sources->count(
            $extractor,
            FlowTestCase::extracted($extractor, flow_context()->backend(), new Criteria()),
            false,
        ));

        static::assertSame(0, $sources->statistics()[0]->rows);
    }

    public function test_a_source_never_read_is_not_listed(): void
    {
        $extractor = from_array([['id' => 1]]);
        $sources = new RunCounts();

        $sources->count(
            $extractor,
            FlowTestCase::extracted($extractor, flow_context()->backend(), new Criteria()),
            false,
        );

        static::assertSame([], $sources->statistics());
    }

    public function test_open_returns_the_same_read_per_extractor(): void
    {
        $extractor = from_array([['id' => 1]]);
        $other = from_array([['id' => 2]]);
        $sources = new RunCounts();

        $read = $sources->open($extractor, false);
        $read->counted(5);

        static::assertSame($read, $sources->open($extractor, true));
        static::assertNotSame($read, $sources->open($other, false));
        static::assertSame(5, $sources->statistics()[0]->rows);
        static::assertFalse($sources->statistics()[0]->complete);
    }

    public function test_absorb_leaves_the_output_hash_alone(): void
    {
        $counts = new RunCounts(new WholeOutputHasher(HashAlgorithm::xxh128));
        $other = new RunCounts(new WholeOutputHasher(HashAlgorithm::xxh128));
        $other->absorbOutputHash(
            new DatasetHash(new Hash(1, '00000000000000020000000000000001'), [], HashAlgorithm::xxh128),
        );

        $counts->absorb($other);
        $counts->absorbWorkers($other);

        static::assertEquals(
            new DatasetHash(new Hash(0, '00000000000000000000000000000000'), [], HashAlgorithm::xxh128),
            $counts->outputHash(),
        );
    }

    public function test_without_a_hasher_nothing_is_hashed_and_no_hash_is_given(): void
    {
        $counts = new RunCounts();
        $counts->hashOutput(Rows::fromColumns(schema(), [], 3), new PhpBackend());
        $counts->absorbOutputHash(
            new DatasetHash(new Hash(1, '00000000000000020000000000000001'), [], HashAlgorithm::xxh128),
        );

        static::assertNull($counts->outputHasher());
        static::assertNull($counts->outputHash());
    }

    public function test_rows_with_columns_are_hashed(): void
    {
        $hasher = new WholeOutputHasher(HashAlgorithm::xxh128);
        $counts = new RunCounts($hasher);
        $counts->hashOutput(array_to_rows([['a' => 2]], schema(int_schema('a'))), new PhpBackend());
        $counts->hashOutput(array_to_rows([['a' => 1]], schema(int_schema('a'))), new PhpBackend());

        static::assertSame($hasher, $counts->outputHasher());
        static::assertSame('721f4650154ebb88ac4ec50a605901df', $counts->outputHash()?->total->value);
    }

    public function test_rows_without_columns_hash_as_empty_rows(): void
    {
        /** @var array{1: int, 2: int} $lanes */
        $lanes = unpack('J2', hash('xxh128', '', true));
        $empty = new MultisetDigest($lanes[2], $lanes[1]);
        $counts = new RunCounts(new WholeOutputHasher(HashAlgorithm::xxh128));
        $counts->hashOutput(Rows::fromColumns(schema(), [], 3), new PhpBackend());

        static::assertSame($empty->plus($empty)->plus($empty)->hex(), $counts->outputHash()?->total->value);
    }

    public function test_rows_without_columns_that_absorbed_digests_cover_are_hashed_only_by_those_digests(): void
    {
        $first = new WholeOutputHasher(HashAlgorithm::xxh128);
        $first->add(array_to_rows([['a' => 2]], schema(int_schema('a'))), new PhpBackend());
        $second = new WholeOutputHasher(HashAlgorithm::xxh128);
        $second->add(array_to_rows([['a' => 1]], schema(int_schema('a'))), new PhpBackend());
        $counts = new RunCounts(new WholeOutputHasher(HashAlgorithm::xxh128));
        $counts->absorbOutputHash($first->hash());
        $counts->absorbOutputHash($second->hash());
        $counts->hashOutput(Rows::fromColumns(schema(), [], 1), new PhpBackend());
        $counts->hashOutput(Rows::fromColumns(schema(), [], 1), new PhpBackend());

        static::assertSame('721f4650154ebb88ac4ec50a605901df', $counts->outputHash()?->total->value);
    }

    public function test_rows_without_columns_beyond_the_covered_rows_hash_as_empty_rows(): void
    {
        /** @var array{1: int, 2: int} $lanes */
        $lanes = unpack('J2', hash('xxh128', '', true));
        $empty = new MultisetDigest($lanes[2], $lanes[1]);
        $worker = new WholeOutputHasher(HashAlgorithm::xxh128);
        $worker->add(array_to_rows([['a' => 1], ['a' => 2], ['a' => 3]], schema(int_schema('a'))), new PhpBackend());
        $counts = new RunCounts(new WholeOutputHasher(HashAlgorithm::xxh128));
        $counts->absorbOutputHash($worker->hash());
        $counts->hashOutput(Rows::fromColumns(schema(), [], 2), new PhpBackend());
        $counts->hashOutput(Rows::fromColumns(schema(), [], 2), new PhpBackend());
        $counts->hashOutput(Rows::fromColumns(schema(), [], 1), new PhpBackend());

        static::assertSame(
            MultisetDigest::fromHex($worker->hash()->total->value)->plus($empty)->plus($empty)->hex(),
            $counts->outputHash()?->total->value,
        );
    }

    public function test_a_partitioned_hash_takes_the_partitions_of_the_covered_rows_from_the_partial(): void
    {
        $worker = new PartitionedOutputHasher(refs('country'), HashAlgorithm::xxh128);
        $worker->add(
            array_to_rows([['country' => 'PL', 'id' => 1]], schema(str_schema('country'), int_schema('id'))),
            new PhpBackend(),
        );
        $counts = new RunCounts(new PartitionedOutputHasher(refs('country'), HashAlgorithm::xxh128));
        $counts->absorbOutputHash($worker->hash());
        $counts->hashOutput(Rows::fromColumns(schema(), [], 1), new PhpBackend());

        static::assertEquals($worker->hash(), $counts->outputHash());
    }

    public function test_a_partitioned_hash_refuses_rows_without_columns_that_no_partial_covers(): void
    {
        $counts = new RunCounts(new PartitionedOutputHasher(refs('country'), HashAlgorithm::xxh128));

        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessageIsOrContains(
            'analyze()->withDatasetHash() groups by "country", but a batch has no column "country".',
        );

        $counts->hashOutput(Rows::fromColumns(schema(), [], 1), new PhpBackend());
    }

    public function test_a_partitioned_hash_refuses_the_uncovered_part_of_partly_covered_rows_before_a_first_batch(): void
    {
        $worker = new PartitionedOutputHasher(refs('country'), HashAlgorithm::xxh128);
        $worker->add(
            array_to_rows([['country' => 'PL', 'id' => 1]], schema(str_schema('country'), int_schema('id'))),
            new PhpBackend(),
        );
        $counts = new RunCounts(new PartitionedOutputHasher(refs('country'), HashAlgorithm::xxh128));
        $counts->absorbOutputHash($worker->hash());

        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessageIsOrContains(
            'analyze()->withDatasetHash() groups by "country", but a batch has no column "country".',
        );

        $counts->hashOutput(Rows::fromColumns(schema(), [], 2), new PhpBackend());
    }

    public function test_a_partitioned_hash_puts_uncovered_rows_without_columns_into_the_null_partition_after_a_nullable_first_batch(): void
    {
        /** @var array{1: int, 2: int} $lanes */
        $lanes = unpack('J2', hash('xxh128', '', true));
        $empty = new MultisetDigest($lanes[2], $lanes[1]);
        $nulls = new WholeOutputHasher(HashAlgorithm::xxh128);
        $nulls->add(
            array_to_rows(
                [['country' => null, 'id' => 1]],
                schema(str_schema('country', nullable: true), int_schema('id')),
            ),
            new PhpBackend(),
        );
        $worker = new PartitionedOutputHasher(refs('country'), HashAlgorithm::xxh128);
        $worker->add(
            array_to_rows(
                [['country' => 'PL', 'id' => 2]],
                schema(str_schema('country', nullable: true), int_schema('id')),
            ),
            new PhpBackend(),
        );
        $counts = new RunCounts(new PartitionedOutputHasher(refs('country'), HashAlgorithm::xxh128));
        $counts->hashOutput(
            array_to_rows(
                [['country' => null, 'id' => 1]],
                schema(str_schema('country', nullable: true), int_schema('id')),
            ),
            new PhpBackend(),
        );
        $counts->absorbOutputHash($worker->hash());
        $counts->hashOutput(Rows::fromColumns(schema(), [], 3), new PhpBackend());

        static::assertEquals(
            [
                new PartitionHash(new Partitions(new Partition('country', 'PL')), $worker->hash()->total),
                new PartitionHash(
                    new Partitions(new Partition('country', null)),
                    new Hash(
                        3,
                        MultisetDigest::fromHex($nulls->hash()->total->value)->plus($empty)->plus($empty)->hex(),
                    ),
                ),
            ],
            $counts->outputHash()?->partitions,
        );
    }

    public function test_a_partitioned_hash_refuses_uncovered_rows_without_columns_after_a_not_null_first_batch(): void
    {
        $counts = new RunCounts(new PartitionedOutputHasher(refs('country'), HashAlgorithm::xxh128));
        $counts->hashOutput(
            array_to_rows([['country' => 'PL', 'id' => 1]], schema(str_schema('country'), int_schema('id'))),
            new PhpBackend(),
        );

        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessageIsOrContains(
            'analyze()->withDatasetHash() groups by "country", but a batch has no column "country".',
        );

        $counts->hashOutput(Rows::fromColumns(schema(), [], 1), new PhpBackend());
    }
}
