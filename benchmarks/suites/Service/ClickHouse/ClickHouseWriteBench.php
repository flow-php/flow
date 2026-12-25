<?php

declare(strict_types=1);

namespace Flow\Benchmarks\Service\ClickHouse;

use Flow\Benchmarks\BenchmarkRows;
use Flow\ClickHouse\Client\ClickHouseExtensionTransport;
use Flow\ClickHouse\Client\CurlTransport;
use Generator;
use PhpBench\Attributes as Bench;

use function extension_loaded;

#[Bench\AfterClassMethods('dropWrite')]
final class ClickHouseWriteBench
{
    public function setUpWrite(array $params): void
    {
        new ClickHouseWriteScenario((int) $params['rows'], ClickHouseConnection::http())->setUp();
    }

    public static function dropWrite(): void
    {
        new ClickHouseWriteScenario(BenchmarkRows::count(), ClickHouseConnection::http())->dropTable();
    }

    #[Bench\ParamProviders(['rows', 'transports'])]
    #[Bench\Groups(['service', 'service-clickhouse'])]
    #[Bench\BeforeMethods('setUpWrite')]
    public function bench_clickhouse_write(array $params): void
    {
        new ClickHouseWriteScenario(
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
