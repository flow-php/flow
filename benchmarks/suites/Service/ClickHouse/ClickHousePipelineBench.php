<?php

declare(strict_types=1);

namespace Flow\Benchmarks\Service\ClickHouse;

use Flow\Benchmarks\BenchmarkRows;
use Flow\ClickHouse\Client\ClickHouseExtensionTransport;
use Flow\ClickHouse\Client\CurlTransport;
use Generator;
use PhpBench\Attributes as Bench;

use function extension_loaded;

#[Bench\BeforeClassMethods('seed')]
#[Bench\AfterClassMethods('drop')]
final class ClickHousePipelineBench
{
    public static function seed(): void
    {
        new ClickHousePipelineScenario(BenchmarkRows::count(), ClickHouseConnection::http())->seed();
    }

    public static function drop(): void
    {
        new ClickHousePipelineScenario(BenchmarkRows::count(), ClickHouseConnection::http())->dropTable();
    }

    #[Bench\ParamProviders(['rows', 'transports'])]
    #[Bench\Groups(['pipeline-service', 'service', 'service-clickhouse'])]
    public function bench_pipeline_clickhouse(array $params): void
    {
        new ClickHousePipelineScenario(
            (int) $params['rows'],
            $params['transport'] === ClickHouseExtensionTransport::class
                ? ClickHouseConnection::native()
                : ClickHouseConnection::http(),
        )->run();
    }

    public function rows(): Generator
    {
        $rows = BenchmarkRows::count();

        yield number_format($rows) => ['rows' => $rows];
    }

    public function transports(): Generator
    {
        yield 'curl' => ['transport' => CurlTransport::class];

        if (extension_loaded('clickhouse')) {
            yield 'extension' => ['transport' => ClickHouseExtensionTransport::class];
        }
    }
}
