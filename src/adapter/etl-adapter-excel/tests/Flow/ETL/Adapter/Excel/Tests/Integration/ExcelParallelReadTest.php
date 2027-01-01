<?php

declare(strict_types=1);

namespace Flow\ETL\Adapter\Excel\Tests\Integration;

use Flow\ETL\Adapter\Excel\IO\Extractor\ExcelExtractor;
use Flow\ETL\API\DataFrame;
use Flow\ETL\Operators\Transformer\LimitTransformer;
use Flow\ETL\Operators\Transformer\ScalarFunctionTransformer;
use Flow\ETL\Runtime\Launcher\LaunchCut;
use Flow\ETL\Runtime\Launcher\Launcher;
use Flow\ETL\Tests\Context\CountedWorkers;
use Flow\ETL\Tests\Context\ExtractedRows;
use Flow\ETL\Tests\Context\Launchers;
use Flow\ETL\Tests\Context\WrittenFiles;
use Flow\ETL\Tests\Double\RecordingLauncher;
use Flow\ETL\Tests\FlowIntegrationTestCase;
use Flow\Filesystem\Path;

use function array_column;
use function array_map;
use function Flow\ETL\Adapter\Excel\DSL\from_excel;
use function Flow\ETL\Adapter\Excel\DSL\to_excel;
use function Flow\ETL\DSL\capacity;
use function Flow\ETL\DSL\config_builder;
use function Flow\ETL\DSL\data_frame;
use function Flow\ETL\DSL\infer_schema;
use function Flow\ETL\DSL\int_schema;
use function Flow\ETL\DSL\lit;
use function Flow\ETL\DSL\process_launcher;
use function Flow\ETL\DSL\ref;
use function Flow\ETL\DSL\schema;
use function Flow\ETL\DSL\str_schema;
use function Flow\Filesystem\DSL\path_real;
use function Flow\Types\DSL\type_instance_of;
use function glob;

final class ExcelParallelReadTest extends FlowIntegrationTestCase
{
    public function test_a_parallel_read_equals_the_serial_read_in_order(): void
    {
        $launcher = process_launcher(
            capacity(slots: 2, split_bytes: 1024, threshold_bytes: 1),
            exchange_root: $this->cacheDir,
        );

        $parallel = data_frame(config_builder()->launcher($launcher)->build())
            ->read(from_excel(path_real(__DIR__ . '/../Fixtures/partitioned/group=*/*.xlsx')))
            ->fetch()
            ->toArray();

        static::assertSame(
            ExtractedRows::of(from_excel(path_real(__DIR__ . '/../Fixtures/partitioned/group=*/*.xlsx')))->toArray(),
            $parallel,
        );
        static::assertCount(8, $parallel);
        static::assertSame([], Launchers::runDirectories($this->cacheDir->path()));
        static::assertSame([], glob($this->cacheDir->path() . '/flow-php-launch/flow-php-rows/*') ?: []);
    }

    public function test_an_unbounded_inference_through_workers_equals_the_serial_schema(): void
    {
        $launcher = process_launcher(capacity(slots: 2, threshold_bytes: 1), exchange_root: $this->cacheDir);

        static::assertEquals(
            from_excel(path_real(__DIR__ . '/../Fixtures/partitioned/group=*/*.xlsx'))
                ->inferSchema(infer_schema()->everyRow())
                ->schema(),
            from_excel(path_real(__DIR__ . '/../Fixtures/partitioned/group=*/*.xlsx'))
                ->inferSchema(infer_schema()->everyRow()->sniffWith($launcher))
                ->schema(),
        );
        static::assertSame([], Launchers::runDirectories($this->cacheDir->path()));
    }

    public function test_a_transforming_pipeline_equals_the_serial_run(): void
    {
        $workers = CountedWorkers::in($this->cacheDir->path());
        $launcher = new RecordingLauncher(process_launcher(
            capacity(slots: 2, split_bytes: 1024, threshold_bytes: 1),
            $workers->command,
            exchange_root: $this->cacheDir,
        ));
        $frame = static fn(?Launcher $launcher): DataFrame => data_frame(
            ($launcher === null ? config_builder() : config_builder()->launcher($launcher))->build(),
        )
            ->read(from_excel(path_real(__DIR__ . '/../Fixtures/partitioned/group=*/*.xlsx')))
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

    public function test_rejects_routed_from_workers_equal_the_serial_rejects(): void
    {
        $routed = static fn(Path $directory): array => data_frame()
            ->read(from_excel($directory->suffix('/*.xlsx')))
            ->drop('line')
            ->sortBy([ref('uri'), ref('offset')])
            ->fetch()
            ->toArray();
        $workers = CountedWorkers::in($this->cacheDir->path());
        $launcher = process_launcher(
            capacity(slots: 2, split_bytes: 1024, threshold_bytes: 1),
            $workers->command,
            exchange_root: $this->cacheDir,
        );
        $orders = static fn(Path $rejects): ExcelExtractor => from_excel(path_real(__DIR__
        . '/../Fixtures/corrupted/*.xlsx'))
            ->withSchema(schema(int_schema('id'), str_schema('name')))
            ->withCorruptedRecords(to_excel($rejects->suffix('/{part}.xlsx')));

        $serial = data_frame()
            ->read($orders($this->cacheDir->suffix('/serial')))
            ->fetch()
            ->toArray();
        $parallel = data_frame(config_builder()->launcher($launcher)->build())
            ->read($orders($this->cacheDir->suffix('/parallel')))
            ->fetch()
            ->toArray();

        static::assertSame($serial, $parallel);
        static::assertSame([1, 2, 4, 5, 7], array_column($parallel, 'id'));
        static::assertSame($routed($this->cacheDir->suffix('/serial')), $routed($this->cacheDir->suffix('/parallel')));
        static::assertCount(2, $routed($this->cacheDir->suffix('/parallel')));
        static::assertCount(2, WrittenFiles::under($this->cacheDir->suffix('/parallel')));
        static::assertNotSame([], $workers->started());
    }
}
