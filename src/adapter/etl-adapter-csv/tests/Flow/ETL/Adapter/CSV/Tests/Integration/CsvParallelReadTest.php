<?php

declare(strict_types=1);

namespace Flow\ETL\Adapter\CSV\Tests\Integration;

use Flow\ETL\Adapter\CSV\IO\Extractor\CSVExtractor;
use Flow\ETL\API\DataFrame;
use Flow\ETL\Foundation\Exception\CorruptedRecordException;
use Flow\ETL\Foundation\Exception\RemoteStepException;
use Flow\ETL\Foundation\StageName;
use Flow\ETL\Foundation\StageProgress;
use Flow\ETL\Operators\Transformer\LimitTransformer;
use Flow\ETL\Operators\Transformer\ScalarFunctionFilterTransformer;
use Flow\ETL\Operators\Transformer\ScalarFunctionTransformer;
use Flow\ETL\Runtime\Launcher\LaunchCut;
use Flow\ETL\Runtime\Launcher\Launcher;
use Flow\ETL\Tests\Context\CountedWorkers;
use Flow\ETL\Tests\Context\ExtractedRows;
use Flow\ETL\Tests\Context\Launchers;
use Flow\ETL\Tests\Context\StageEntries;
use Flow\ETL\Tests\Context\WrittenFiles;
use Flow\ETL\Tests\Double\RecordingLauncher;
use Flow\ETL\Tests\Double\RecordingProgress;
use Flow\ETL\Tests\FlowIntegrationTestCase;
use Flow\Filesystem\Path;
use LogicException;
use PHPUnit\Framework\Attributes\TestWith;

use function array_column;
use function array_map;
use function count;
use function Flow\ETL\Adapter\CSV\from_csv;
use function Flow\ETL\Adapter\CSV\to_csv;
use function Flow\ETL\DSL\capacity;
use function Flow\ETL\DSL\config_builder;
use function Flow\ETL\DSL\data_frame;
use function Flow\ETL\DSL\infer_schema;
use function Flow\ETL\DSL\int_schema;
use function Flow\ETL\DSL\lit;
use function Flow\ETL\DSL\process_launcher;
use function Flow\ETL\DSL\ref;
use function Flow\ETL\DSL\schema;
use function Flow\ETL\DSL\skip_rows_handler;
use function Flow\ETL\DSL\str_schema;
use function Flow\ETL\DSL\to_array;
use function Flow\Filesystem\DSL\path_real;
use function Flow\Types\DSL\type_instance_of;
use function glob;

final class CsvParallelReadTest extends FlowIntegrationTestCase
{
    public function test_a_parallel_read_equals_the_serial_read_in_order(): void
    {
        $launcher = process_launcher(
            capacity(slots: 2, split_bytes: 16, threshold_bytes: 1),
            exchange_root: $this->cacheDir,
        );

        $parallel = data_frame(config_builder()->launcher($launcher)->build())
            ->read(from_csv(path_real(__DIR__ . '/../Fixtures/partitioned/group=*/*.csv')))
            ->fetch()
            ->toArray();

        static::assertSame(
            ExtractedRows::of(from_csv(path_real(__DIR__ . '/../Fixtures/partitioned/group=*/*.csv')))->toArray(),
            $parallel,
        );
        static::assertCount(8, $parallel);
        static::assertSame([], Launchers::runDirectories($this->cacheDir->path()));
        static::assertSame([], glob($this->cacheDir->path() . '/flow-php-launch/flow-php-rows/*') ?: []);
    }

    /**
     * @param int<1, max> $splitBytes
     */
    #[TestWith([8 << 20])]
    #[TestWith([16])]
    public function test_an_unbounded_inference_through_workers_equals_the_serial_schema(int $splitBytes): void
    {
        $launcher = process_launcher(
            capacity(slots: 2, split_bytes: $splitBytes, threshold_bytes: 1),
            exchange_root: $this->cacheDir,
        );

        static::assertEquals(
            from_csv(path_real(__DIR__ . '/../Fixtures/partitioned/group=*/*.csv'))
                ->inferSchema(infer_schema()->everyRow())
                ->schema(),
            from_csv(path_real(__DIR__ . '/../Fixtures/partitioned/group=*/*.csv'))
                ->inferSchema(infer_schema()->everyRow()->sniffWith($launcher))
                ->schema(),
        );
        static::assertSame([], Launchers::runDirectories($this->cacheDir->path()));
    }

    public function test_an_unbounded_inference_through_workers_reports_every_sniffed_row_as_the_infer_stage(): void
    {
        $handedOver = new RecordingLauncher();
        from_csv(path_real(__DIR__ . '/../Fixtures/partitioned/group=*/*.csv'))
            ->inferSchema(infer_schema()->everyRow()->sniffWith($handedOver))
            ->schema();
        [$sniffer, $units] = $handedOver->sniffs[0] ?? throw new LogicException('the inference hands its sniffer over');
        $run = StageEntries::startedRun();
        $inference = $run->throttle->stage(StageName::infer);

        process_launcher(
            capacity(slots: 2, split_bytes: 8 << 20, threshold_bytes: 1),
            exchange_root: $this->cacheDir,
        )->sniff($sniffer, $units, $inference);
        $inference->done();
        $run->throttle->beatNow();

        $pulse = $run->recording->pulses()[0] ?? throw new LogicException('the heartbeat beat');
        static::assertSame(
            [[StageName::infer, 8, true]],
            array_map(static fn(StageProgress $stage): array => [
                $stage->name,
                $stage->count,
                $stage->endedAtSeconds !== null,
            ], $pulse->stages),
        );
        static::assertSame(0, $pulse->rowsRead);
        static::assertSame([], Launchers::runDirectories($this->cacheDir->path()));
    }

    public function test_an_inference_through_workers_ends_with_the_peak_memory_of_its_workers(): void
    {
        $handedOver = new RecordingLauncher();
        from_csv(path_real(__DIR__ . '/../Fixtures/partitioned/group=*/*.csv'))
            ->inferSchema(infer_schema()->everyRow()->sniffWith($handedOver))
            ->schema();
        [$sniffer, $units] = $handedOver->sniffs[0] ?? throw new LogicException('the inference hands its sniffer over');
        $progress = new RecordingProgress();
        $progress->everySeconds = 1.0;

        process_launcher(
            capacity(slots: 2, split_bytes: 8 << 20, threshold_bytes: 1),
            exchange_root: $this->cacheDir,
        )->sniff($sniffer, $units, $progress);

        static::assertCount(1, $progress->ended);
        static::assertGreaterThan(0, $progress->ended[0][3]);
    }

    public function test_a_transforming_pipeline_equals_the_serial_run(): void
    {
        $workers = CountedWorkers::in($this->cacheDir->path());
        $launcher = new RecordingLauncher(process_launcher(
            capacity(slots: 2, split_bytes: 16, threshold_bytes: 1),
            $workers->command,
            exchange_root: $this->cacheDir,
        ));
        $frame = static fn(?Launcher $launcher): DataFrame => data_frame(
            ($launcher === null ? config_builder() : config_builder()->launcher($launcher))->build(),
        )
            ->read(from_csv(path_real(__DIR__ . '/../Fixtures/partitioned/group=*/*.csv')))
            ->withColumn('marker', lit('x'))
            ->limit(1);

        static::assertSame($frame(null)->fetch()->toArray(), $frame($launcher)->fetch()->toArray());
        static::assertCount(1, $frame($launcher)->fetch()->toArray());
        static::assertSame(
            [ScalarFunctionTransformer::class, LimitTransformer::class],
            array_map(
                static fn(object $step): string => $step::class,
                type_instance_of(LaunchCut::class)
                    ->assert(LaunchCut::of($launcher->reads[0][0], $launcher->reads[0][3]))
                    ->shipped(),
            ),
        );
        static::assertNotSame([], $workers->started());
        static::assertSame([], Launchers::runDirectories($this->cacheDir->path()));
        static::assertSame([], glob($this->cacheDir->path() . '/flow-php-launch/flow-php-rows/*') ?: []);
    }

    public function test_a_filter_csv_cannot_prune_with_runs_in_the_workers(): void
    {
        $workers = CountedWorkers::in($this->cacheDir->path());
        $launcher = new RecordingLauncher(process_launcher(
            capacity(slots: 2, split_bytes: 16, threshold_bytes: 1),
            $workers->command,
            exchange_root: $this->cacheDir,
        ));
        $frame = static fn(?Launcher $launcher): DataFrame => data_frame(
            ($launcher === null ? config_builder() : config_builder()->launcher($launcher))->build(),
        )
            ->read(from_csv(path_real(__DIR__ . '/../Fixtures/partitioned/group=*/*.csv')))
            ->filter(ref('id')->greaterThan(lit(2)));

        static::assertSame($frame(null)->fetch()->toArray(), $frame($launcher)->fetch()->toArray());
        static::assertCount(6, $frame($launcher)->fetch()->toArray());
        static::assertSame(
            [ScalarFunctionFilterTransformer::class],
            array_map(
                static fn(object $step): string => $step::class,
                type_instance_of(LaunchCut::class)
                    ->assert(LaunchCut::of($launcher->reads[0][0], $launcher->reads[0][3]))
                    ->shipped(),
            ),
        );
        static::assertNotSame([], $workers->started());
        static::assertSame([], Launchers::runDirectories($this->cacheDir->path()));
    }

    public function test_rejects_routed_from_workers_equal_the_serial_rejects(): void
    {
        $workers = CountedWorkers::in($this->cacheDir->path());
        $routed = static fn(Path $directory): array => data_frame()
            ->read(from_csv($directory->suffix('/*.csv')))
            ->drop('line')
            ->sortBy([ref('uri'), ref('offset')])
            ->fetch()
            ->toArray();
        $launcher = process_launcher(
            capacity(slots: 2, split_bytes: 16, threshold_bytes: 1),
            $workers->command,
            exchange_root: $this->cacheDir,
        );
        $orders = static fn(Path $rejects): CSVExtractor => from_csv(path_real(__DIR__
        . '/../Fixtures/corrupted/orders.csv'))
            ->withSchema(schema(int_schema('id'), str_schema('name')))
            ->withCorruptedRecords(to_csv($rejects->suffix('/{part}.csv')));

        $serial = data_frame()
            ->read($orders($this->cacheDir->suffix('/serial')))
            ->fetch()
            ->toArray();
        $parallel = data_frame(config_builder()->launcher($launcher)->build())
            ->read($orders($this->cacheDir->suffix('/parallel')))
            ->fetch()
            ->toArray();

        static::assertSame($serial, $parallel);
        static::assertSame([1, 2, 4, 5, 7, 8, 10, 12, 13, 14], array_column($parallel, 'id'));
        static::assertSame($routed($this->cacheDir->suffix('/serial')), $routed($this->cacheDir->suffix('/parallel')));
        static::assertCount(4, $routed($this->cacheDir->suffix('/parallel')));
        static::assertGreaterThan(1, count(WrittenFiles::under($this->cacheDir->suffix('/parallel'))));
        static::assertNotSame([], $workers->started());
    }

    public function test_a_reject_loader_without_part_reads_in_this_process(): void
    {
        $workers = CountedWorkers::in($this->cacheDir->path());
        $routed = static fn(Path $directory): array => data_frame()
            ->read(from_csv($directory->suffix('/*.csv')))
            ->drop('line')
            ->sortBy([ref('uri'), ref('offset')])
            ->fetch()
            ->toArray();
        $launcher = process_launcher(
            capacity(slots: 2, split_bytes: 16, threshold_bytes: 1),
            $workers->command,
            exchange_root: $this->cacheDir,
        );
        $orders = static fn(Path $rejects): CSVExtractor => from_csv(path_real(__DIR__
        . '/../Fixtures/corrupted/orders.csv'))
            ->withSchema(schema(int_schema('id'), str_schema('name')))
            ->withCorruptedRecords(to_csv($rejects->suffix('/rejects.csv')));

        $serial = data_frame()
            ->read($orders($this->cacheDir->suffix('/serial')))
            ->fetch()
            ->toArray();
        $parallel = data_frame(config_builder()->launcher($launcher)->build())
            ->read($orders($this->cacheDir->suffix('/parallel')))
            ->fetch()
            ->toArray();

        static::assertSame($serial, $parallel);
        static::assertSame($routed($this->cacheDir->suffix('/serial')), $routed($this->cacheDir->suffix('/parallel')));
        static::assertSame([], $workers->started());
    }

    public function test_a_reject_loader_under_a_limit_past_a_streaming_processor_reads_in_this_process(): void
    {
        $workers = CountedWorkers::in($this->cacheDir->path());
        $routed = static fn(Path $directory): array => data_frame()
            ->read(from_csv($directory->suffix('/*.csv')))
            ->drop('line')
            ->sortBy([ref('uri'), ref('offset')])
            ->fetch()
            ->toArray();
        $launcher = process_launcher(
            capacity(slots: 2, split_bytes: 16, threshold_bytes: 1),
            $workers->command,
            exchange_root: $this->cacheDir,
        );
        $frame = fn(?Launcher $launcher, string $rejects): DataFrame => data_frame(
            ($launcher === null ? config_builder() : config_builder()->launcher($launcher))->build(),
        )
            ->read(
                from_csv(path_real(__DIR__ . '/../Fixtures/corrupted/orders.csv'))
                    ->withSchema(schema(int_schema('id'), str_schema('name')))
                    ->withCorruptedRecords(to_csv($this->cacheDir->suffix($rejects . '/{part}.csv'))),
            )
            ->batchSize(2)
            ->limit(3);

        static::assertSame(
            $frame(null, '/serial')->fetch()->toArray(),
            $frame($launcher, '/parallel')->fetch()->toArray(),
        );
        static::assertSame($routed($this->cacheDir->suffix('/serial')), $routed($this->cacheDir->suffix('/parallel')));
        static::assertSame([], $workers->started());
    }

    public function test_an_undescribable_reject_loader_reads_in_this_process(): void
    {
        $workers = CountedWorkers::in($this->cacheDir->path());
        $launcher = process_launcher(
            capacity(slots: 2, split_bytes: 16, threshold_bytes: 1),
            $workers->command,
            exchange_root: $this->cacheDir,
        );
        $serialRejects = [];
        $parallelRejects = [];

        $serial = data_frame()
            ->read(
                from_csv(path_real(__DIR__ . '/../Fixtures/corrupted/orders.csv'))
                    ->withSchema(schema(int_schema('id'), str_schema('name')))
                    ->withCorruptedRecords(to_array($serialRejects)),
            )
            ->fetch()
            ->toArray();
        $parallel = data_frame(config_builder()->launcher($launcher)->build())
            ->read(
                from_csv(path_real(__DIR__ . '/../Fixtures/corrupted/orders.csv'))
                    ->withSchema(schema(int_schema('id'), str_schema('name')))
                    ->withCorruptedRecords(to_array($parallelRejects)),
            )
            ->fetch()
            ->toArray();

        static::assertSame($serial, $parallel);
        static::assertCount(4, $parallelRejects);
        static::assertSame($serialRejects, $parallelRejects);
        static::assertSame([], $workers->started());
    }

    public function test_a_corrupted_record_refused_in_a_worker_is_caught_as_serial_catches_it(): void
    {
        $launcher = process_launcher(
            capacity(slots: 2, split_bytes: 16, threshold_bytes: 1),
            exchange_root: $this->cacheDir,
        );
        $orders = static fn(): CSVExtractor => from_csv(path_real(__DIR__ . '/../Fixtures/corrupted/orders.csv'))
            ->withSchema(schema(int_schema('id'), str_schema('name')));

        try {
            data_frame()->read($orders())->fetch();
            static::fail('A corrupted record without a reject loader is refused');
        } catch (CorruptedRecordException $serial) {
        }

        try {
            data_frame(config_builder()->launcher($launcher)->build())->read($orders())->fetch();
            static::fail('A corrupted record without a reject loader is refused from a worker');
        } catch (CorruptedRecordException $parallel) {
            static::assertSame([$serial->uri, $serial->offset, $serial->reason, $serial->record, $serial->fields], [
                $parallel->uri,
                $parallel->offset,
                $parallel->reason,
                $parallel->record,
                $parallel->fields,
            ]);
            static::assertInstanceOf(RemoteStepException::class, $parallel->getPrevious());
        }
    }

    public function test_a_handler_that_skips_rows_never_skips_a_corrupted_record_in_a_worker(): void
    {
        $launcher = process_launcher(
            capacity(slots: 2, split_bytes: 16, threshold_bytes: 1),
            exchange_root: $this->cacheDir,
        );
        $orders = from_csv(path_real(__DIR__ . '/../Fixtures/corrupted/orders.csv'))
            ->withSchema(schema(int_schema('id'), str_schema('name')));

        $this->expectException(CorruptedRecordException::class);

        data_frame(config_builder()->launcher($launcher)->build())
            ->read($orders)
            ->onError(skip_rows_handler())
            ->fetch();
    }

    public function test_a_shipped_step_using_mbstring_runs_in_a_worker(): void
    {
        $workers = CountedWorkers::in($this->cacheDir->path());
        $launcher = process_launcher(
            capacity(slots: 2, split_bytes: 16, threshold_bytes: 1),
            $workers->command,
            exchange_root: $this->cacheDir,
        );
        $frame = static fn(?Launcher $launcher): DataFrame => data_frame(
            ($launcher === null ? config_builder() : config_builder()->launcher($launcher))->build(),
        )
            ->read(from_csv(path_real(__DIR__ . '/../Fixtures/partitioned/group=*/*.csv')))
            ->withColumn('masked', ref('value')->sanitize());

        static::assertSame($frame(null)->fetch()->toArray(), $frame($launcher)->fetch()->toArray());
        static::assertNotSame([], $workers->started());
    }
}
