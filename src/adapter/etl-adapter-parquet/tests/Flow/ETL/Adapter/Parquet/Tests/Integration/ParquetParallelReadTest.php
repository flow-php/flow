<?php

declare(strict_types=1);

namespace Flow\ETL\Adapter\Parquet\Tests\Integration;

use Flow\ETL\Foundation\Describe\Description;
use Flow\ETL\Foundation\StageName;
use Flow\ETL\Foundation\StageProgress;
use Flow\ETL\Tests\Context\DescribeRoundTrip;
use Flow\ETL\Tests\Context\ExtractedRows;
use Flow\ETL\Tests\Context\Launchers;
use Flow\ETL\Tests\Context\StageEntries;
use Flow\ETL\Tests\Double\RecordingHeartbeat;
use Flow\ETL\Tests\Double\SteppingClock;
use Flow\ETL\Tests\FlowIntegrationTestCase;
use Flow\ETL\Values\Join\JoinType;
use Flow\ETL\Values\Memory\Unit;
use Flow\Parquet\Engine\PhpParquetEngine;
use Flow\Parquet\ParquetFile\Compressions;
use LogicException;
use PHPUnit\Framework\Attributes\RequiresPhpExtension;

use function array_map;
use function count;
use function Flow\ETL\Adapter\Parquet\from_parquet;
use function Flow\ETL\Adapter\Parquet\to_parquet;
use function Flow\ETL\DSL\analyze;
use function Flow\ETL\DSL\capacity;
use function Flow\ETL\DSL\config_builder;
use function Flow\ETL\DSL\data_frame;
use function Flow\ETL\DSL\from_array;
use function Flow\ETL\DSL\hash_join;
use function Flow\ETL\DSL\join_on;
use function Flow\ETL\DSL\process_launcher;
use function Flow\Types\DSL\type_instance_of;
use function range;

// Workers start with `php -n` and only the extensions the reader declares: a gzip file needs zlib declared.
final class ParquetParallelReadTest extends FlowIntegrationTestCase
{
    public function test_a_parallel_php_engine_read_of_gzip_files_equals_the_serial_read(): void
    {
        foreach (['a', 'b', 'c'] as $file => $name) {
            data_frame(config_builder()->build())
                ->read(from_array(array_map(
                    static fn(int $id): array => ['id' => $id, 'name' => $name . $id],
                    range($file * 10, ($file * 10) + 9),
                )))
                ->write(to_parquet(
                    $this->cacheDir->suffix("/{$name}.parquet"),
                    compressions: Compressions::GZIP,
                    engine: new PhpParquetEngine(),
                ))
                ->run();
        }

        $launcher = process_launcher(capacity(slots: 2, threshold_bytes: 1), exchange_root: $this->cacheDir);

        $parallel = data_frame(config_builder()->launcher($launcher)->build())
            ->read(from_parquet($this->cacheDir->suffix('/*.parquet'), engine: new PhpParquetEngine()))
            ->fetch()
            ->toArray();

        static::assertCount(30, $parallel);
        static::assertSame(
            ExtractedRows::of(from_parquet(
                $this->cacheDir->suffix('/*.parquet'),
                engine: new PhpParquetEngine(),
            ))->toArray(),
            $parallel,
        );
        static::assertSame([], Launchers::runDirectories($this->cacheDir->path()));
    }

    #[RequiresPhpExtension('flow_php')]
    public function test_a_parallel_read_with_no_engine_runs_the_flow_php_engine_in_the_workers(): void
    {
        $source = $this->cacheDir->suffix('/orders.parquet');
        data_frame(config_builder()->build())
            ->read(from_array(array_map(static fn(int $id): array => ['id' => $id], range(1, 30))))
            ->write(to_parquet($source))
            ->run();
        $launcher = process_launcher(
            capacity(slots: 2, split_bytes: 200, threshold_bytes: 1),
            exchange_root: $this->cacheDir,
        );

        $shipped = DescribeRoundTrip::rebuilt(from_parquet($source)->reader())->describe();
        $batches = type_instance_of(Description::class)->assert($shipped?->data['batches'] ?? null);
        $engine = type_instance_of(Description::class)->assert($batches->data['engine'] ?? null);
        $parallel = data_frame(config_builder()->launcher($launcher)->build())
            ->read(from_parquet($source))
            ->fetch()
            ->toArray();
        $report = data_frame(config_builder()->launcher($launcher)->build())
            ->read(from_parquet($source))
            ->run(analyze());

        static::assertSame('Flow\ETL\Adapter\Parquet\IO\Engine\FlowPhpParquetEngine', $engine->data['engine'] ?? null);
        static::assertEqualsCanonicalizing(['bcmath', 'flow_php', 'json', 'zlib'], $shipped?->extensions());
        static::assertNotSame([], $report->statistics()->processes->workers);
        static::assertSame(ExtractedRows::of(from_parquet($source))->toArray(), $parallel);
    }

    public function test_a_parallel_read_of_a_file_with_an_exact_row_count_has_that_total(): void
    {
        $source = $this->cacheDir->suffix('/orders.parquet');
        // a glob of files only estimates its rows; one file has its exact count
        data_frame(config_builder()->build())
            ->read(from_array(array_map(static fn(int $id): array => ['id' => $id], range(1, 30))))
            ->write(to_parquet($source))
            ->run();
        $recording = new RecordingHeartbeat();

        $report = data_frame(
            config_builder()
                ->launcher(process_launcher(
                    capacity(slots: 2, split_bytes: 200, threshold_bytes: 1),
                    exchange_root: $this->cacheDir,
                ))
                ->clock(new SteppingClock())
                ->heartbeat($recording, everySeconds: 1)
                ->build(),
        )
            ->read(from_parquet($source))
            ->run(analyze());

        $last = $recording->pulses()[count($recording->pulses()) - 1] ?? throw new LogicException('the run beat');

        static::assertNotSame([], $report->statistics()->processes->workers);
        static::assertSame(
            [[StageName::read, $source->location(), 30, 30]],
            array_map(static fn(StageProgress $stage): array => [
                $stage->name,
                $stage->subject,
                $stage->count,
                $stage->total,
            ], $last->stages),
        );
    }

    public function test_a_right_side_read_again_after_its_broadcast_gave_up_keeps_its_total_and_ends_at_its_rows(): void
    {
        $left = $this->cacheDir->suffix('/orders.parquet');
        $right = $this->cacheDir->suffix('/customers.parquet');
        data_frame(config_builder()->build())
            ->read(from_array(array_map(
                static fn(int $id): array => ['id' => $id, 'customer' => $id % 20],
                range(1, 30),
            )))
            ->write(to_parquet($left))
            ->run();
        data_frame(config_builder()->build())
            ->read(from_array(array_map(
                static fn(int $id): array => ['code' => $id, 'name' => 'c' . $id],
                range(0, 19),
            )))
            ->write(to_parquet($right))
            ->run();
        $recording = new RecordingHeartbeat();

        $report = data_frame(
            config_builder()
                ->launcher(process_launcher(
                    capacity(slots: 2, split_bytes: 200, threshold_bytes: 1),
                    exchange_root: $this->cacheDir,
                ))
                ->clock(new SteppingClock())
                ->heartbeat($recording, everySeconds: 1)
                ->join(hash_join()->broadcastLimit(Unit::fromBytes(1)))
                ->build(),
        )
            ->read(from_parquet($left))
            ->join(data_frame()->read(from_parquet($right)), join_on(['customer' => 'code'], 'r_'), JoinType::inner)
            ->run(analyze());

        $last = $recording->pulses()[count($recording->pulses()) - 1] ?? throw new LogicException('the run beat');

        static::assertNotSame([], $report->statistics()->processes->workers);
        static::assertSame(50, $last->rowsRead);
        static::assertEqualsCanonicalizing(
            [[$left->location(), 30, 30], [$right->location(), 20, 20]],
            array_map(
                static fn(StageProgress $stage): array => [
                    $stage->subject,
                    $stage->count,
                    $stage->total,
                ],
                StageEntries::named([$last], StageName::read)[0] ?? [],
            ),
        );
    }
}
