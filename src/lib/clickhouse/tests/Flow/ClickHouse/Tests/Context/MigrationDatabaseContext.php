<?php

declare(strict_types=1);

namespace Flow\ClickHouse\Tests\Context;

use Flow\ClickHouse\Client\Client;
use Flow\ClickHouse\Migrations\Configuration;
use Flow\ClickHouse\Migrations\Migrator;
use Flow\ClickHouse\Migrations\Repository\AvailableMigration;
use Flow\ClickHouse\Migrations\Store\ClickHouseMigrationStore;
use Flow\ClickHouse\Tests\Double\FakeMigrationRepository;

use function array_column;
use function Flow\ClickHouse\DSL\clickhouse_catalog;
use function Flow\ClickHouse\DSL\clickhouse_client;
use function Flow\ClickHouse\DSL\clickhouse_connection_dsn;
use function Flow\ClickHouse\DSL\clickhouse_curl_transport;
use function Flow\ClickHouse\DSL\clickhouse_extension_transport;
use function Flow\ClickHouse\DSL\clickhouse_manual_catalog_provider;
use function Flow\Types\DSL\type_list;
use function Flow\Types\DSL\type_string;
use function getenv;

final readonly class MigrationDatabaseContext
{
    public Client $client;

    public Configuration $configuration;

    private Client $server;

    public function __construct(
        private string $database,
        string $transport = 'curl',
    ) {
        $parameters = clickhouse_connection_dsn((string) getenv('CLICKHOUSE_URL'));
        $this->server = clickhouse_client(clickhouse_curl_transport($parameters));
        $this->client = clickhouse_client(
            $transport === 'extension'
                ? clickhouse_extension_transport(
                    clickhouse_connection_dsn((string) getenv('CLICKHOUSE_NATIVE_URL'))->withDatabase($database),
                )
                : clickhouse_curl_transport($parameters->withDatabase($database)),
        );
        $this->configuration = new Configuration(
            $this->client,
            clickhouse_manual_catalog_provider(clickhouse_catalog([])),
            '/app/migrations',
            'App\\Migrations',
        );
    }

    public function create(): void
    {
        $this->drop();
        $this->server->execute('CREATE DATABASE ' . $this->database);
    }

    public function drop(): void
    {
        $this->server->execute('DROP DATABASE IF EXISTS ' . $this->database . ' SYNC');
    }

    public function migrator(AvailableMigration ...$migrations): Migrator
    {
        return new Migrator(
            new FakeMigrationRepository(...$migrations),
            new ClickHouseMigrationStore($this->configuration),
            $this->configuration,
        );
    }

    /**
     * @return list<string>
     */
    public function tables(): array
    {
        return type_list(type_string())
            ->assert(array_column(
                $this->client->fetchAll('SELECT name FROM system.tables WHERE database = {database:String} ORDER BY name', [
                    'database' => $this->database,
                ]),
                'name',
            ));
    }
}
