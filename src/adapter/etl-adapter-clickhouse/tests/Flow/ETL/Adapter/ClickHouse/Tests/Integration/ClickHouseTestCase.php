<?php

declare(strict_types=1);

namespace Flow\ETL\Adapter\ClickHouse\Tests\Integration;

use Flow\ClickHouse\Client\Client;
use Flow\ETL\Tests\FlowTestCase;

use function Flow\ClickHouse\DSL\clickhouse_client;
use function Flow\ClickHouse\DSL\clickhouse_connection_dsn;
use function Flow\ClickHouse\DSL\clickhouse_curl_transport;
use function Flow\ClickHouse\DSL\clickhouse_extension_transport;
use function getenv;

abstract class ClickHouseTestCase extends FlowTestCase
{
    protected Client $client;

    /** @var list<string> */
    protected array $tables = [];

    protected function setUp(): void
    {
        $this->client = $this->client('curl');
    }

    protected function tearDown(): void
    {
        foreach ($this->tables as $table) {
            $this->client->execute("DROP TABLE IF EXISTS {$table}");
        }
    }

    protected function client(string $transport): Client
    {
        $variable = $transport === 'extension' ? 'CLICKHOUSE_NATIVE_URL' : 'CLICKHOUSE_URL';
        $dsn = getenv($variable);

        if ($dsn === false || $dsn === '') {
            static::fail("{$variable} environment variable is not set");
        }

        return clickhouse_client(
            $transport === 'extension'
                ? clickhouse_extension_transport(clickhouse_connection_dsn($dsn))
                : clickhouse_curl_transport(clickhouse_connection_dsn($dsn)),
        );
    }

    protected function createTable(string $table, string $columns): void
    {
        $this->tables[] = $table;
        $this->client->execute("DROP TABLE IF EXISTS {$table}");
        $this->client->execute("CREATE TABLE {$table} ({$columns}) ENGINE = MergeTree ORDER BY tuple()");
    }
}
