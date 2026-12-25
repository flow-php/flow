<?php

declare(strict_types=1);

namespace Flow\Benchmarks\Service\ClickHouse;

use Flow\Benchmarks\BenchmarkRows;
use Flow\ClickHouse\Client\ClickHouseExtensionTransport;
use Flow\ClickHouse\Client\CurlTransport;
use Generator;
use PhpBench\Attributes as Bench;

use function extension_loaded;

#[Bench\BeforeClassMethods('seedRead')]
#[Bench\AfterClassMethods('dropRead')]
final class ClickHouseReadBench
{
    public static function seedRead(): void
    {
        new ClickHouseReadScenario(BenchmarkRows::count(), ClickHouseConnection::http())->seed();
    }

    public static function dropRead(): void
    {
        new ClickHouseReadScenario(BenchmarkRows::count(), ClickHouseConnection::http())->dropTable();
    }

    #[Bench\ParamProviders(['rows', 'transports'])]
    #[Bench\Groups(['service', 'service-clickhouse'])]
    public function bench_clickhouse_read(array $params): void
    {
        new ClickHouseReadScenario(
            (int) $params['rows'],
            $params['transport'] === ClickHouseExtensionTransport::class
                ? ClickHouseConnection::native()
                : ClickHouseConnection::http(),
        )->run();
    }

    #[Bench\ParamProviders(['rows', 'transports'])]
    #[Bench\Groups(['service', 'service-clickhouse'])]
    public function bench_clickhouse_stream_read(array $params): void
    {
        new ClickHouseReadScenario(
            (int) $params['rows'],
            $params['transport'] === ClickHouseExtensionTransport::class
                ? ClickHouseConnection::native()
                : ClickHouseConnection::http(),
        )->runStream();
    }

    #[Bench\ParamProviders(['rows', 'limits', 'transports'])]
    #[Bench\Groups(['service', 'service-clickhouse'])]
    public function bench_limit_pushdown(array $params): void
    {
        new ClickHouseReadScenario(
            (int) $params['rows'],
            $params['transport'] === ClickHouseExtensionTransport::class
                ? ClickHouseConnection::native()
                : ClickHouseConnection::http(),
            $params['limit'] === null ? null : (int) $params['limit'],
        )->run();
    }

    public function limits(): Generator
    {
        yield 'none' => ['limit' => null];

        yield '1000' => ['limit' => 1000];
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
