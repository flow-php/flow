<?php

declare(strict_types=1);

namespace Flow\ClickHouse\Tests\Integration;

use Flow\ClickHouse\Client\Client;
use Flow\ClickHouse\Client\Transport;
use PHPUnit\Framework\TestCase;

use function Flow\ClickHouse\DSL\clickhouse_client;
use function Flow\ClickHouse\DSL\clickhouse_connection_dsn;
use function Flow\ClickHouse\DSL\clickhouse_curl_transport;
use function Flow\ClickHouse\DSL\clickhouse_extension_transport;
use function getenv;

abstract class ClickHouseTestCase extends TestCase
{
    /** @var list<string> */
    protected array $tables = [];

    protected Transport $transport;

    protected function setUp(): void
    {
        $this->transport = $this->transport('curl');
    }

    protected function tearDown(): void
    {
        foreach ($this->tables as $table) {
            $this->transport->execute("DROP TABLE IF EXISTS {$table}");
        }
    }

    protected function client(string $transport): Client
    {
        return clickhouse_client($this->transport($transport));
    }

    protected function createTable(string $table, string $columns): void
    {
        $this->tables[] = $table;
        $this->transport->execute("DROP TABLE IF EXISTS {$table}");
        $this->transport->execute("CREATE TABLE {$table} ({$columns}) ENGINE = MergeTree ORDER BY tuple()");
    }

    /**
     * @param array<string, string> $settings
     */
    protected function transport(string $transport, array $settings = []): Transport
    {
        $variable = $transport === 'extension' ? 'CLICKHOUSE_NATIVE_URL' : 'CLICKHOUSE_URL';
        $dsn = getenv($variable);

        if ($dsn === false || $dsn === '') {
            static::fail("{$variable} environment variable is not set");
        }

        $parameters = clickhouse_connection_dsn($dsn)->withSettings($settings);

        return $transport === 'extension'
            ? clickhouse_extension_transport($parameters)
            : clickhouse_curl_transport($parameters);
    }
}
