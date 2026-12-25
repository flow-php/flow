<?php

declare(strict_types=1);

namespace Flow\ClickHouse\Tests\Context;

use ArrayObject;
use DateTimeImmutable;
use Flow\ClickHouse\Client\QuerySummary;
use Flow\ClickHouse\Migrations\Configuration;
use Flow\ClickHouse\Migrations\MigrationMode;
use Flow\ClickHouse\Migrations\Migrator;
use Flow\ClickHouse\Migrations\Repository\AvailableMigration;
use Flow\ClickHouse\Migrations\Store\ExecutedMigration;
use Flow\ClickHouse\Migrations\Version;
use Flow\ClickHouse\Migrations\VersionResolver;
use Flow\ClickHouse\Tests\Double\FakeMigrationRepository;
use Flow\ClickHouse\Tests\Double\FakeMigrationStore;
use Flow\ClickHouse\Tests\Double\ScriptedTransport;
use Flow\ClickHouse\Tests\Double\SpyMigrationLock;

use function array_map;
use function Flow\ClickHouse\DSL\clickhouse_catalog;
use function Flow\ClickHouse\DSL\clickhouse_client;
use function Flow\ClickHouse\DSL\clickhouse_connection_params;
use function Flow\ClickHouse\DSL\clickhouse_manual_catalog_provider;

final readonly class MigratorContext
{
    /** @var ArrayObject<int, string> */
    public ArrayObject $calls;

    public SpyMigrationLock $lock;

    public FakeMigrationStore $store;

    public ScriptedTransport $transport;

    public function __construct()
    {
        $this->calls = new ArrayObject();
        $this->lock = new SpyMigrationLock($this->calls);
        $this->store = new FakeMigrationStore($this->calls);
        $this->transport = new ScriptedTransport(clickhouse_connection_params('shop'));
    }

    public function executed(string ...$versions): void
    {
        foreach ($versions as $version) {
            $this->store->records[] = ExecutedMigration::executed(
                Version::fromString($version),
                new DateTimeImmutable('2027-01-04 12:00:00 UTC'),
                100,
                2,
            );
        }
    }

    /**
     * @param list<AvailableMigration> $migrations
     * @param array<string, mixed> $attributes
     */
    public function migrator(
        array $migrations = [],
        MigrationMode $mode = MigrationMode::ALL_PENDING,
        array $attributes = [],
        ?string $tableDatabase = null,
    ): Migrator {
        return new Migrator(
            new FakeMigrationRepository(...$migrations),
            $this->store,
            new Configuration(
                clickhouse_client($this->transport),
                clickhouse_manual_catalog_provider(clickhouse_catalog([])),
                '/app/migrations',
                'App\\Migrations',
                tableDatabase: $tableDatabase,
                attributes: $attributes,
                mode: $mode,
                lock: $this->lock,
            ),
        );
    }

    /**
     * @param list<AvailableMigration> $migrations
     */
    public function resolver(array $migrations): VersionResolver
    {
        return new VersionResolver(new FakeMigrationRepository(...$migrations), $this->store);
    }

    /**
     * @return list<string>
     */
    public function states(): array
    {
        return array_map(
            static fn(ExecutedMigration $row): string => $row->state . ' ' . (string) $row->version,
            $this->store->records,
        );
    }

    public function willRunStatements(int $count): void
    {
        for ($i = 0; $i < $count; $i++) {
            $this->transport->willSummarize(new QuerySummary(null, 0, 0, 0, 0));
        }
    }
}
