<?php

declare(strict_types=1);

namespace Flow\ETL\Tests\Unit\Runtime\Task;

use Flow\ETL\Foundation\Clock\FakeClock;
use Flow\ETL\Foundation\Describe\Description;
use Flow\ETL\Foundation\Describe\Json;
use Flow\ETL\Foundation\Describe\Rebuild;
use Flow\ETL\Foundation\Exception\InvalidArgumentException;
use Flow\ETL\Foundation\Hash\HashAlgorithm;
use Flow\ETL\Foundation\Progress;
use Flow\ETL\Foundation\StageName;
use Flow\ETL\Foundation\StageProgress;
use Flow\ETL\Foundation\VoidProgress;
use Flow\ETL\IO\Extractor\File\FileSplit;
use Flow\ETL\IO\Loader;
use Flow\ETL\Kernels\Bucketing\HashBucketing;
use Flow\ETL\Operators\Transformer\DropColumnsTransformer;
use Flow\ETL\Operators\Transformer\LimitTransformer;
use Flow\ETL\Operators\Transformer\RenameColumnTransformer;
use Flow\ETL\Operators\Transformer\ScalarFunctionFilterTransformer;
use Flow\ETL\Operators\Transformer\ScalarFunctionTransformer;
use Flow\ETL\Planning\Physical\PipelineSteps;
use Flow\ETL\Runtime\ErrorHandler\SkipRows;
use Flow\ETL\Runtime\Executor\PartitionedOutputHasher;
use Flow\ETL\Runtime\Executor\WholeOutputHasher;
use Flow\ETL\Runtime\Task\DigestedCount;
use Flow\ETL\Runtime\Task\HandBack;
use Flow\ETL\Runtime\Task\HashedInputs;
use Flow\ETL\Runtime\Task\HashPartition;
use Flow\ETL\Runtime\Task\PipelineTask;
use Flow\ETL\Runtime\Task\SplitInput;
use Flow\ETL\Runtime\Worker\ExchangeHeartbeat;
use Flow\ETL\Runtime\Worker\WorkerContext;
use Flow\ETL\Tests\Context\FloeFilesContext;
use Flow\ETL\Tests\Context\PipelineTasks;
use Flow\ETL\Tests\Context\ReaderRoundTrip;
use Flow\ETL\Tests\Context\RowsStorageContext;
use Flow\ETL\Tests\Context\StageEntries;
use Flow\ETL\Tests\Double\Described;
use Flow\ETL\Tests\Double\DescribedSpyStorage;
use Flow\ETL\Tests\Double\FailingReader;
use Flow\ETL\Tests\Double\MemoryExchange;
use Flow\ETL\Tests\Double\RecordingHeartbeat;
use Flow\ETL\Tests\Double\ThrowingDescribedLoader;
use Flow\ETL\Tests\Double\ThrowingOnIdTransformer;
use Flow\ETL\Values\Column\PhpBackend;
use Flow\ETL\Values\Rows;
use Flow\ETL\Values\Schema;
use Flow\Filesystem\Path;
use LogicException;
use PHPUnit\Framework\TestCase;
use RuntimeException;
use SplObjectStorage;
use Throwable;

use function array_column;
use function array_filter;
use function array_map;
use function array_sum;
use function array_values;
use function Flow\ETL\DSL\array_to_rows;
use function Flow\ETL\DSL\config_builder;
use function Flow\ETL\DSL\first;
use function Flow\ETL\DSL\flow_context;
use function Flow\ETL\DSL\int_schema;
use function Flow\ETL\DSL\lit;
use function Flow\ETL\DSL\ref;
use function Flow\ETL\DSL\refs;
use function Flow\ETL\DSL\schema;
use function Flow\ETL\DSL\sum;
use function Flow\Filesystem\DSL\native_local_filesystem;
use function Flow\Floe\DSL\from_floe;
use function Flow\Floe\DSL\to_floe;
use function Flow\Types\DSL\type_array;
use function Flow\Types\DSL\type_integer;
use function Flow\Types\DSL\type_map;
use function range;

final class PipelineTaskTest extends TestCase
{
    public function test_a_map_runs_before_the_output(): void
    {
        $storage = DescribedSpyStorage::over($this->root->suffix('/buckets'), 7);

        static::assertSame(
            [
                'counts' => [
                    'source_rows' => 20,
                    'complete' => true,
                    'output_rows' => 2,
                    'limit_reached' => false,
                ],
                'written' => [],
                'read_failure' => null,
            ],
            PipelineTasks::shuffled(
                $this->root->suffix('/a.floe'),
                [PipelineTasks::odd()],
                $storage,
                new HandBack('b0'),
                PipelineTasks::oddShuffle(),
            )->handle(flow_context(), PipelineTasks::launch($this->root->suffix('/a.floe'))),
        );
        static::assertSame(
            [
                [
                    'odd' => 1,
                    'id_sum' => ['count' => 10, 'sum' => ['int' => 100, 'float' => null, 'compensation' => 0.0]],
                ],
                [
                    'odd' => 0,
                    'id_sum' => ['count' => 10, 'sum' => ['int' => 110, 'float' => null, 'compensation' => 0.0]],
                ],
            ],
            RowsStorageContext::rows($storage->get('b0')),
        );
    }

    public function test_a_hash_partition_output_reports_rows_per_bucket(): void
    {
        $storage = DescribedSpyStorage::over($this->root->suffix('/buckets'), 7);

        $result = PipelineTasks::shuffled(
            $this->root->suffix('/a.floe'),
            [PipelineTasks::odd()],
            $storage,
            new HashPartition(['odd'], 'shuffle-r-0', 4),
            PipelineTasks::oddShuffle(),
        )->handle(flow_context(), PipelineTasks::launch($this->root->suffix('/a.floe')));

        $rows = type_map(type_integer(), type_integer())->assert($result['written']['rows'] ?? null);

        static::assertSame(2, type_integer()->assert($result['counts']['output_rows'] ?? null));
        static::assertSame(2, array_sum($rows));

        foreach ($rows as $bucket => $count) {
            static::assertCount(
                $count,
                RowsStorageContext::rows($storage->get(HashBucketing::id('shuffle-r-0', '0', $bucket))),
            );
        }
    }

    public function test_a_reader_failure_keeps_the_partitions_written_before_it(): void
    {
        $storage = DescribedSpyStorage::over($this->root->suffix('/buckets'), 7);
        $result = PipelineTasks::shuffled(
            $this->root->suffix('/a.floe'),
            [PipelineTasks::odd()],
            $storage,
            new HashPartition(['odd'], 'shuffle-r-0', 4),
            PipelineTasks::oddShuffle(),
        )->handle(flow_context(), WorkerContext::readOnly()->withReaders([
            new FailingReader(from_floe($this->root->suffix('/a.floe'))->withBatchSize(5)->reader(), 2, 'a.floe'),
        ]));

        $rows = type_map(type_integer(), type_integer())->assert($result['written']['rows'] ?? null);

        static::assertNotNull($result['read_failure']);
        static::assertSame(10, type_integer()->assert($result['counts']['source_rows'] ?? null));
        static::assertSame(2, array_sum($rows));

        $partials = [];

        foreach ($rows as $bucket => $_) {
            foreach (RowsStorageContext::rows($storage->get(HashBucketing::id('shuffle-r-0', '0', $bucket))) as $row) {
                $partials[] = type_array()->assert($row['id_sum'])['count'];
            }
        }

        static::assertSame([5, 5], $partials);
    }

    public Path $root;

    protected function setUp(): void
    {
        $this->root = ReaderRoundTrip::scratch('run-segment');
        FloeFilesContext::writeSections(native_local_filesystem(), $this->root->uri() . '/a.floe', 4, 5);
    }

    protected function tearDown(): void
    {
        native_local_filesystem()->rm($this->root);
    }

    public function test_the_steps_run_on_the_split_and_the_rows_go_to_the_bucket(): void
    {
        $storage = DescribedSpyStorage::over($this->root->suffix('/buckets'), 7);

        static::assertSame(
            [
                'counts' => [
                    'source_rows' => 20,
                    'complete' => true,
                    'output_rows' => 10,
                    'limit_reached' => false,
                ],
                'written' => [],
                'read_failure' => null,
            ],
            PipelineTasks::over(
                $this->root->suffix('/a.floe'),
                [
                    new ScalarFunctionFilterTransformer(ref('id')->greaterThan(lit(10))),
                    new ScalarFunctionTransformer('twice', ref('id')->multiply(lit(2))),
                ],
                $storage,
                'b0',
            )->handle(flow_context(), PipelineTasks::launch($this->root->suffix('/a.floe'))),
        );
        static::assertSame(range(22, 40, 2), array_column(RowsStorageContext::rows($storage->get('b0')), 'twice'));
    }

    public function test_no_bucket_hands_nothing_back_and_counts_the_rows(): void
    {
        $storage = DescribedSpyStorage::over($this->root->suffix('/buckets'), 7);

        static::assertSame(
            [
                'counts' => [
                    'source_rows' => 20,
                    'complete' => true,
                    'output_rows' => 10,
                    'limit_reached' => false,
                ],
                'written' => [],
                'read_failure' => null,
            ],
            PipelineTasks::over(
                $this->root->suffix('/a.floe'),
                [new ScalarFunctionFilterTransformer(ref('id')->greaterThan(lit(10)))],
                $storage,
                null,
            )->handle(flow_context(), PipelineTasks::launch($this->root->suffix('/a.floe'))),
        );
        static::assertSame([], RowsStorageContext::rows($storage->get('b0')));
    }

    public function test_a_digested_count_reports_the_partition_hashes_of_the_steps_output(): void
    {
        $file = $this->root->suffix('/a.floe');
        $expected = new PartitionedOutputHasher(refs(ref('id')), HashAlgorithm::xxh128);
        $expected->add(
            array_to_rows(
                array_map(static fn(int $id): array => ['id' => $id], range(11, 20)),
                schema(int_schema('id')),
            ),
            new PhpBackend(),
        );

        $message = new PipelineTask(
            new SplitInput(0, new FileSplit($file, 0, null)),
            new PipelineSteps([new ScalarFunctionFilterTransformer(ref('id')->greaterThan(lit(10)))]),
            new DigestedCount(new PartitionedOutputHasher(refs(ref('id')), HashAlgorithm::xxh128)),
            DescribedSpyStorage::over($this->root->suffix('/buckets'), 7),
            new VoidProgress(),
        )->handle(flow_context(), PipelineTasks::launch($this->root->suffix('/a.floe')));

        static::assertSame($expected->hash()->normalize(), $message['written']);
        static::assertSame(10, $message['counts']['output_rows'] ?? null);
    }

    public function test_a_digested_count_hashes_the_rows_of_a_step_that_drops_every_column(): void
    {
        $file = $this->root->suffix('/a.floe');
        $expected = new WholeOutputHasher(HashAlgorithm::xxh128);
        $expected->add(Rows::fromColumns(new Schema(), [], 20), new PhpBackend());

        $message = new PipelineTask(
            new SplitInput(0, new FileSplit($file, 0, null)),
            new PipelineSteps([new DropColumnsTransformer('id')]),
            new DigestedCount(new WholeOutputHasher(HashAlgorithm::xxh128)),
            DescribedSpyStorage::over($this->root->suffix('/buckets'), 7),
            new VoidProgress(),
        )->handle(flow_context(), PipelineTasks::launch($this->root->suffix('/a.floe')));

        static::assertSame($expected->hash()->normalize(), $message['written']);
        static::assertSame(20, $message['counts']['output_rows'] ?? null);
    }

    public function test_a_local_limit_stops_the_read_and_reports_it(): void
    {
        $storage = DescribedSpyStorage::over($this->root->suffix('/buckets'), 7);

        static::assertSame(
            [
                'counts' => [
                    'source_rows' => 10,
                    'complete' => false,
                    'output_rows' => 7,
                    'limit_reached' => true,
                ],
                'written' => [],
                'read_failure' => null,
            ],
            PipelineTasks::over($this->root->suffix('/a.floe'), [new LimitTransformer(7)], $storage, 'b0')->handle(
                flow_context(),
                PipelineTasks::launch($this->root->suffix('/a.floe')),
            ),
        );
        static::assertSame(range(1, 7), array_column(RowsStorageContext::rows($storage->get('b0')), 'id'));
    }

    public function test_conjuncts_are_applied_in_the_worker(): void
    {
        $storage = DescribedSpyStorage::over($this->root->suffix('/buckets'), 7);

        static::assertSame(
            [
                'counts' => [
                    'source_rows' => 3,
                    'complete' => true,
                    'output_rows' => 3,
                    'limit_reached' => false,
                ],
                'written' => [],
                'read_failure' => null,
            ],
            new PipelineTask(new SplitInput(0, new FileSplit($this->root->suffix('/a.floe'), 0, null), null, null, [ref(
                'id',
            )->lessThan(lit(
                4,
            ))]), new PipelineSteps([]), new HandBack('b0'), $storage, new VoidProgress())->handle(flow_context(), PipelineTasks::launch($this->root->suffix('/a.floe'))),
        );
        static::assertSame([1, 2, 3], array_column(RowsStorageContext::rows($storage->get('b0')), 'id'));
    }

    public function test_a_reader_failure_returns_what_the_split_produced(): void
    {
        $storage = DescribedSpyStorage::over($this->root->suffix('/buckets'), 7);
        $extractor = from_floe($this->root->suffix('/a.floe'))->withBatchSize(5);

        $result = new PipelineTask(
            new SplitInput(0, new FileSplit($this->root->suffix('/a.floe'), 0, null)),
            new PipelineSteps([new ScalarFunctionFilterTransformer(ref('id')->greaterThan(lit(2)))]),
            new HandBack('b0'),
            $storage,
            new VoidProgress(),
        )->handle(flow_context(), WorkerContext::readOnly()->withReaders([
            new FailingReader($extractor->reader(), 2, 'a.floe'),
        ]));

        static::assertSame(
            [
                'source_rows' => 10,
                'complete' => false,
                'output_rows' => 8,
                'limit_reached' => false,
            ],
            $result['counts'],
        );
        static::assertSame([], $result['written']);
        static::assertSame(RuntimeException::class, $result['read_failure']['class'] ?? null);
        static::assertStringContainsString('reader failed', $result['read_failure']['output']);
        static::assertSame(range(3, 10), array_column(RowsStorageContext::rows($storage->get('b0')), 'id'));
    }

    public function test_a_reader_failure_counted_for_the_worker_heartbeat_is_still_reported(): void
    {
        $extractor = from_floe($this->root->suffix('/a.floe'))->withBatchSize(5);
        $config = config_builder()
            ->clock(new FakeClock())
            ->heartbeat(new ExchangeHeartbeat(new MemoryExchange(), 7), everySeconds: 1)
            ->build();

        $result = new PipelineTask(
            new SplitInput(0, new FileSplit($this->root->suffix('/a.floe'), 0, null)),
            new PipelineSteps(),
            new HandBack('b0'),
            DescribedSpyStorage::over($this->root->suffix('/buckets'), 7),
            new VoidProgress(),
        )->handle(
            flow_context($config),
            WorkerContext::readOnly()->withReaders([
                new FailingReader($extractor->reader(), 2, 'a.floe'),
            ]),
        );

        static::assertSame(
            ['source_rows' => 10, 'complete' => false, 'output_rows' => 10, 'limit_reached' => false],
            $result['counts'],
        );
        static::assertSame(RuntimeException::class, $result['read_failure']['class'] ?? null);
    }

    public function test_a_step_failure_propagates_out_of_the_task(): void
    {
        $storage = DescribedSpyStorage::over($this->root->suffix('/buckets'), 7);
        $thrown = null;

        try {
            PipelineTasks::over(
                $this->root->suffix('/a.floe'),
                [new ThrowingDescribedLoader()],
                $storage,
                'b0',
            )->handle(flow_context(), PipelineTasks::launch($this->root->suffix('/a.floe')));
        } catch (Throwable $e) {
            $thrown = $e;
        }

        static::assertNotNull($thrown);
        static::assertStringContainsString('loader failed', $thrown->getMessage());
        static::assertSame([], RowsStorageContext::rows($storage->get('b0')));
    }

    public function test_skip_rows_skips_a_failing_batch_in_the_worker(): void
    {
        $storage = DescribedSpyStorage::over($this->root->suffix('/buckets'), 7);

        static::assertSame(
            [
                'counts' => [
                    'source_rows' => 20,
                    'complete' => true,
                    'output_rows' => 15,
                    'limit_reached' => false,
                ],
                'written' => [],
                'read_failure' => null,
            ],
            new PipelineTask(
                new SplitInput(0, new FileSplit($this->root->suffix('/a.floe'), 0, null)),
                new PipelineSteps([new ThrowingOnIdTransformer(8)]),
                new HandBack('b0'),
                $storage,
                new VoidProgress(),
            )->handle(
                flow_context()->withErrorHandler(new SkipRows()),
                PipelineTasks::launch($this->root->suffix('/a.floe')),
            ),
        );
        static::assertSame(
            [...range(1, 5), ...range(11, 20)],
            array_column(RowsStorageContext::rows($storage->get('b0')), 'id'),
        );
    }

    public function test_the_reduce_processors_run_on_the_bucket_in_split_order(): void
    {
        $storage = DescribedSpyStorage::over($this->root->suffix('/buckets'), 7);
        $shuffle = PipelineTasks::oddShuffle(sum(ref('id')), first(ref('id')));

        static::assertSame(
            [
                'counts' => [
                    'source_rows' => 4,
                    'complete' => true,
                    'output_rows' => 2,
                    'limit_reached' => false,
                ],
                'written' => [],
                'read_failure' => null,
            ],
            new PipelineTask(
                PipelineTasks::partials($shuffle, $storage),
                new PipelineSteps($shuffle->reduce),
                new HandBack('bucket-r-3'),
                $storage,
                new VoidProgress(),
            )->handle(flow_context(), PipelineTasks::launch($this->root->suffix('/a.floe'))),
        );
        static::assertSame(
            [['odd' => 1, 'id_sum' => 100.0, 'id_first' => 1], ['odd' => 0, 'id_sum' => 110.0, 'id_first' => 2]],
            RowsStorageContext::rows($storage->get('bucket-r-3')),
        );
    }

    public function test_a_split_counts_its_rows_as_read_for_the_worker_heartbeat(): void
    {
        $clock = new FakeClock();
        $exchange = new MemoryExchange();
        $config = config_builder()
            ->clock($clock)
            ->heartbeat(new ExchangeHeartbeat($exchange, 7), everySeconds: 1)
            ->build();

        PipelineTasks::over(
            $this->root->suffix('/a.floe'),
            [],
            DescribedSpyStorage::over($this->root->suffix('/buckets'), 7),
            null,
        )->handle(flow_context($config), PipelineTasks::launch($this->root->suffix('/a.floe')));
        $clock->modify('+1 second');
        $config->heartbeat()?->beatWhenDue();

        static::assertSame(20, Json::decode($exchange->reports()[7] ?? '{}')['rows'] ?? null);
    }

    public function test_a_limit_still_stops_the_read_of_a_split_counted_for_the_worker_heartbeat(): void
    {
        $clock = new FakeClock();
        $exchange = new MemoryExchange();
        $config = config_builder()
            ->clock($clock)
            ->heartbeat(new ExchangeHeartbeat($exchange, 7), everySeconds: 1)
            ->build();

        $result = PipelineTasks::over(
            $this->root->suffix('/a.floe'),
            [new LimitTransformer(7)],
            DescribedSpyStorage::over($this->root->suffix('/buckets'), 7),
            'b0',
        )->handle(flow_context($config), PipelineTasks::launch($this->root->suffix('/a.floe')));
        $clock->modify('+1 second');
        $config->heartbeat()?->beatWhenDue();

        static::assertSame(10, type_integer()->assert($result['counts']['source_rows'] ?? null));
        static::assertSame(10, Json::decode($exchange->reports()[7] ?? '{}')['rows'] ?? null);
    }

    public function test_bucket_rows_are_not_counted_as_read_again_for_the_worker_heartbeat(): void
    {
        $clock = new FakeClock();
        $exchange = new MemoryExchange();
        $config = config_builder()
            ->clock($clock)
            ->heartbeat(new ExchangeHeartbeat($exchange, 7), everySeconds: 1)
            ->build();
        $storage = DescribedSpyStorage::over($this->root->suffix('/buckets'), 7);
        $shuffle = PipelineTasks::oddShuffle();

        new PipelineTask(
            PipelineTasks::partials($shuffle, $storage),
            new PipelineSteps($shuffle->reduce),
            new HandBack('bucket-r-3'),
            $storage,
            new VoidProgress(),
        )->handle(flow_context($config), PipelineTasks::launch($this->root->suffix('/a.floe')));
        $clock->modify('+1 second');
        $config->heartbeat()?->beatWhenDue();

        static::assertSame(0, Json::decode($exchange->reports()[7] ?? '{}')['rows'] ?? null);
    }

    public function test_the_steps_after_the_reduce_run_in_the_bucket(): void
    {
        $storage = DescribedSpyStorage::over($this->root->suffix('/buckets'), 7);
        $shuffle = PipelineTasks::oddShuffle();

        new PipelineTask(
            PipelineTasks::partials($shuffle, $storage),
            new PipelineSteps([...$shuffle->reduce, new RenameColumnTransformer('id_sum', 'total')]),
            new HandBack('bucket-r-3'),
            $storage,
            new VoidProgress(),
        )->handle(flow_context(), PipelineTasks::launch($this->root->suffix('/a.floe')));

        static::assertSame(
            [['odd' => 1, 'total' => 100.0], ['odd' => 0, 'total' => 110.0]],
            RowsStorageContext::rows($storage->get('bucket-r-3')),
        );
    }

    public function test_a_limit_after_a_reduce_breaker_reads_the_whole_bucket(): void
    {
        $storage = DescribedSpyStorage::over($this->root->suffix('/buckets'), 7);
        $shuffle = PipelineTasks::oddShuffle();

        $result = new PipelineTask(
            PipelineTasks::partials($shuffle, $storage),
            new PipelineSteps([...$shuffle->reduce, new LimitTransformer(1)]),
            new HandBack('bucket-r-3'),
            $storage,
            new VoidProgress(),
        )->handle(flow_context(), PipelineTasks::launch($this->root->suffix('/a.floe')));

        static::assertSame(1, $result['counts']['output_rows'] ?? null);
        static::assertTrue($result['counts']['complete'] ?? null);
        static::assertFalse($result['counts']['limit_reached'] ?? null);
        static::assertCount(1, RowsStorageContext::rows($storage->get('bucket-r-3')));
    }

    public function test_a_limit_on_the_bucket_stops_its_read_and_reports_it(): void
    {
        $storage = DescribedSpyStorage::over($this->root->suffix('/buckets'), 7);

        $result = new PipelineTask(
            PipelineTasks::partials(PipelineTasks::oddShuffle(), $storage),
            new PipelineSteps([new LimitTransformer(1)]),
            new HandBack('bucket-r-3'),
            $storage,
            new VoidProgress(),
        )->handle(flow_context(), PipelineTasks::launch($this->root->suffix('/a.floe')));

        static::assertSame(1, $result['counts']['output_rows'] ?? null);
        static::assertFalse($result['counts']['complete'] ?? null);
        static::assertTrue($result['counts']['limit_reached'] ?? null);
    }

    public function test_a_reduce_failure_propagates_out_of_the_task(): void
    {
        $storage = DescribedSpyStorage::over($this->root->suffix('/buckets'), 7);
        $storage->append('plain-0-3', array_to_rows(
            [['id' => 1, 'odd' => 1]],
            schema(int_schema('id'), int_schema('odd')),
        ));
        $storage->close('plain-0-3');
        $thrown = null;

        try {
            new PipelineTask(
                new HashedInputs([['plain-0-3']], [1]),
                new PipelineSteps(PipelineTasks::oddShuffle()->reduce),
                new HandBack('bucket-r-3'),
                $storage,
                new VoidProgress(),
            )->handle(flow_context(), PipelineTasks::launch($this->root->suffix('/a.floe')));
        } catch (Throwable $e) {
            $thrown = $e;
        }

        static::assertNotNull($thrown);
        static::assertStringContainsString('id_sum', $thrown->getMessage());
        static::assertSame([], RowsStorageContext::rows($storage->get('bucket-r-3')));
    }

    public function test_describe_round_trips(): void
    {
        $description = PipelineTasks::over(
            $this->root->suffix('/a.floe'),
            [new ScalarFunctionFilterTransformer(ref('id')->greaterThan(lit(10))), new LimitTransformer(3)],
            DescribedSpyStorage::over($this->root->suffix('/buckets'), 7),
            'b0',
        )->describe();

        static::assertNotNull($description);
        static::assertTrue($description->sensitive());
    }

    public function test_from_description_refuses_a_step_that_is_no_loader_transformer_or_processor(): void
    {
        $data = PipelineTasks::over(
            $this->root->suffix('/a.floe'),
            [],
            DescribedSpyStorage::over($this->root->suffix('/buckets'), 7),
            'b0',
        )
            ->describe()
            ?->normalize() ?? [];
        $data['data']['steps'] = [new Described('x')->describe()->normalize()];

        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessageIsOrContains('is neither a Loader, a Transformer nor a Processor');

        new Rebuild()->of($data, PipelineTask::class);
    }

    public function test_a_rebuilt_task_reads_into_the_read_entry_of_the_progress_it_was_built_with(): void
    {
        [$read, $parentId] = StageEntries::startedRun()->opened(StageName::read);
        $workerRecording = new RecordingHeartbeat();
        $workerConfig = config_builder()->heartbeat($workerRecording, everySeconds: 1)->build();
        $worker = $workerConfig->heartbeat() ?? throw new LogicException('a heartbeat is configured');
        $file = $this->root->suffix('/a.floe');
        $description = new PipelineTask(
            new SplitInput(0, new FileSplit($file, 0, null)),
            new PipelineSteps([]),
            new HandBack(null),
            DescribedSpyStorage::over($this->root->suffix('/buckets'), 7),
            $read,
        )->describe();
        static::assertNotNull($description);
        $task = new Rebuild($worker)->object(Description::fromArray($description->normalize()), PipelineTask::class);

        $task->handle(flow_context($workerConfig), PipelineTasks::launch($this->root->suffix('/a.floe')));
        $worker->beatNow();

        static::assertSame(
            [[$parentId, StageName::read, 20]],
            array_map(static fn(StageProgress $stage): array => [
                $stage->id,
                $stage->name,
                $stage->count,
            ], $workerRecording->pulses()[0]->stages),
        );
    }

    public function test_write_stages_survive_the_description_by_step_index(): void
    {
        [$write, $parentId] = StageEntries::startedRun()->opened(StageName::write);
        $workerRecording = new RecordingHeartbeat();
        $workerConfig = config_builder()->heartbeat($workerRecording, everySeconds: 1)->build();
        $worker = $workerConfig->heartbeat() ?? throw new LogicException('a heartbeat is configured');
        $file = $this->root->suffix('/a.floe');
        $loader = to_floe($this->root->suffix('/out/part.floe'));
        /** @var SplObjectStorage<Loader, Progress> $writes */
        $writes = new SplObjectStorage();
        $writes->offsetSet($loader, $write);
        $description = new PipelineTask(
            new SplitInput(0, new FileSplit($file, 0, null)),
            new PipelineSteps([new RenameColumnTransformer('id', 'key'), $loader], null, null, $writes),
            new HandBack(null),
            DescribedSpyStorage::over($this->root->suffix('/buckets'), 7),
            new VoidProgress(),
        )->describe();
        static::assertNotNull($description);
        $task = new Rebuild($worker)->object(Description::fromArray($description->normalize()), PipelineTask::class);

        $task->handle(flow_context($workerConfig), PipelineTasks::launch($this->root->suffix('/a.floe')));
        $worker->beatNow();

        static::assertSame(
            [[$parentId, StageName::write, 20]],
            array_map(static fn(StageProgress $stage): array => [
                $stage->id,
                $stage->name,
                $stage->count,
            ], array_values(array_filter($workerRecording->pulses()[0]->stages, static fn(StageProgress $stage): bool => $stage->name === StageName::write))),
        );
    }
}
