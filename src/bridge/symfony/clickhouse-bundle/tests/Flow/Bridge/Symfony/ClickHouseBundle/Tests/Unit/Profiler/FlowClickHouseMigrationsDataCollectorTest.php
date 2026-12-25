<?php

declare(strict_types=1);

namespace Flow\Bridge\Symfony\ClickHouseBundle\Tests\Unit\Profiler;

use DateTimeImmutable;
use Flow\Bridge\Symfony\ClickHouseBundle\Profiler\FlowClickHouseMigrationsDataCollector;
use Flow\Bridge\Symfony\ClickHouseBundle\Tests\Double\FakeMigrationStore;
use Flow\ClickHouse\Migrations\Configuration;
use Flow\ClickHouse\Migrations\Direction;
use Flow\ClickHouse\Migrations\Migration;
use Flow\ClickHouse\Migrations\MigrationContext;
use Flow\ClickHouse\Migrations\Migrator;
use Flow\ClickHouse\Migrations\Repository\AvailableMigration;
use Flow\ClickHouse\Migrations\Store\ExecutedMigration;
use Flow\ClickHouse\Migrations\Version;
use Flow\ClickHouse\Tests\Double\FakeMigrationRepository;
use Flow\ClickHouse\Tests\Double\ScriptedTransport;
use PHPUnit\Framework\TestCase;
use RuntimeException;
use Symfony\Component\HttpFoundation\Request;
use Symfony\Component\HttpFoundation\Response;

use function array_column;
use function array_map;
use function Flow\ClickHouse\DSL\clickhouse_client;
use function Flow\ClickHouse\DSL\clickhouse_client_catalog_provider;
use function Flow\ClickHouse\DSL\clickhouse_connection_dsn;

final class FlowClickHouseMigrationsDataCollectorTest extends TestCase
{
    protected FlowClickHouseMigrationsDataCollector $collector;

    protected FakeMigrationStore $store;

    protected function setUp(): void
    {
        $client = clickhouse_client(new ScriptedTransport(clickhouse_connection_dsn('http://localhost/shop')));
        $configuration = new Configuration(
            $client,
            clickhouse_client_catalog_provider($client),
            '/app/migrations',
            'App\\Migrations',
        );
        $this->store = new FakeMigrationStore();
        $this->collector = new FlowClickHouseMigrationsDataCollector(
            'default',
            new Migrator(
                new FakeMigrationRepository(...array_map(
                    static fn(string $version): AvailableMigration => new AvailableMigration(
                        Version::fromString($version),
                        'migration_' . $version,
                        new class implements Migration {
                            public function migrate(MigrationContext $context): void {}
                        },
                        null,
                    ),
                    ['20270101000001', '20270101000002', '20270101000003', '20270101000004'],
                )),
                $this->store,
                $configuration,
            ),
            $configuration,
        );
    }

    public function test_get_name_is_flow_clickhouse_migrations(): void
    {
        static::assertSame('flow_clickhouse_migrations', $this->collector->getName());
    }

    public function test_collects_every_state_and_the_error_of_a_failed_version(): void
    {
        $at = new DateTimeImmutable('2027-01-02 10:00:00');
        $this->store->records = [
            ExecutedMigration::executed(Version::fromString('20270101000001'), $at, 12, 1),
            ExecutedMigration::failed(
                Direction::DOWN,
                Version::fromString('20270101000002'),
                $at,
                5,
                0,
                'Unknown type Nope',
            ),
            ExecutedMigration::started(Direction::UP, Version::fromString('20270101000003'), $at),
            ExecutedMigration::executed(Version::fromString('20260101000000'), $at, 3, 1),
        ];

        $this->collector->collect(new Request(), new Response());

        static::assertSame('default', $this->collector->getConnection());
        static::assertSame(5, $this->collector->getTotalCount());
        static::assertSame(1, $this->collector->getExecutedCount());
        static::assertSame(2, $this->collector->getFailedCount());
        static::assertSame(1, $this->collector->getPendingCount());
        static::assertSame(1, $this->collector->getUnavailableCount());
        static::assertNull($this->collector->getError());
        static::assertSame(
            [
                'version' => '20270101000001',
                'name' => 'migration_20270101000001',
                'state' => 'executed',
                'executedAt' => '2027-01-02 10:00:00',
                'executionTimeMs' => 12,
                'error' => null,
                'direction' => 'up',
            ],
            $this->collector->getMigrations()[0],
        );
        static::assertSame(
            ['executed', 'failed', 'failed', 'pending', 'unavailable'],
            array_column($this->collector->getMigrations(), 'state'),
        );
        static::assertSame(
            [null, 'Unknown type Nope', null, null, null],
            array_column($this->collector->getMigrations(), 'error'),
        );
        static::assertSame(
            [
                'tableName' => 'flow_migrations',
                'tableDatabase' => 'shop',
                'directory' => '/app/migrations',
                'namespace' => 'App\\Migrations',
                'mode' => 'all_pending',
            ],
            $this->collector->getConfiguration(),
        );
        static::assertFalse($this->store->isInitialized());
    }

    public function test_a_server_that_does_not_answer_gives_the_message(): void
    {
        $this->store->readFailure = new RuntimeException('ClickHouse does not answer.');

        $this->collector->collect(new Request(), new Response());

        static::assertSame('ClickHouse does not answer.', $this->collector->getError());
        static::assertSame(0, $this->collector->getTotalCount());
        static::assertSame(0, $this->collector->getFailedCount());
        static::assertSame([], $this->collector->getMigrations());
        static::assertNull($this->collector->getConfiguration());
    }

    public function test_collect_reads_once_for_a_request_and_again_after_reset(): void
    {
        $this->collector->collect(new Request(), new Response());
        $this->collector->collect(new Request(), new Response());

        static::assertSame(1, $this->store->reads());
        static::assertSame(4, $this->collector->getPendingCount());

        $this->collector->reset();

        static::assertSame(0, $this->collector->getTotalCount());
        static::assertSame('', $this->collector->getConnection());

        $this->collector->collect(new Request(), new Response());

        static::assertSame(2, $this->store->reads());
    }
}
