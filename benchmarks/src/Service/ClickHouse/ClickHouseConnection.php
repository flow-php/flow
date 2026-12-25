<?php

declare(strict_types=1);

namespace Flow\Benchmarks\Service\ClickHouse;

use Flow\Benchmarks\Service\Services;
use Flow\ClickHouse\Client\Client;
use Flow\ClickHouse\Exception\QueryException;
use Flow\ClickHouse\Schema\Table;
use Flow\ETL\Tests\Double\FakeRandomOrdersExtractor;
use RuntimeException;

use function Flow\ClickHouse\DSL\clickhouse_client;
use function Flow\ClickHouse\DSL\clickhouse_connection_dsn;
use function Flow\ClickHouse\DSL\clickhouse_curl_transport;
use function Flow\ClickHouse\DSL\clickhouse_extension_transport;
use function Flow\ClickHouse\DSL\clickhouse_table_options;
use function Flow\ETL\Adapter\ClickHouse\to_clickhouse_schema_table;

final class ClickHouseConnection
{
    public static function http(): Client
    {
        return self::connected(
            clickhouse_client(clickhouse_curl_transport(clickhouse_connection_dsn(Services::clickhouseUrl()))),
            'CLICKHOUSE_URL',
        );
    }

    public static function native(): Client
    {
        $parameters = clickhouse_connection_dsn(Services::clickhouseNativeUrl());

        // with the server default, each native insert waits in the async insert queue
        return self::connected(
            clickhouse_client(clickhouse_extension_transport($parameters->withSettings([
                ...$parameters->settings(),
                'async_insert' => '0',
            ]))),
            'CLICKHOUSE_NATIVE_URL',
        );
    }

    public static function createTable(Client $client, string $table): void
    {
        $client->execute(self::table($table)->toSql());
    }

    public static function dropTable(Client $client, string $table): void
    {
        $client->execute(self::table($table)->toDropSqlIfExists());
    }

    private static function connected(Client $client, string $variable): Client
    {
        try {
            $client->execute('SELECT 1');
        } catch (QueryException $e) {
            throw new RuntimeException(
                'ClickHouse benchmarks need a running server. Start the docker compose services (docker compose up -d clickhouse) or override '
                    . $variable
                    . '. Original error: '
                    . $e->getMessage(),
                previous: $e,
            );
        }

        return $client;
    }

    private static function table(string $name): Table
    {
        return to_clickhouse_schema_table(
            new FakeRandomOrdersExtractor()->schema(),
            $name,
            options: clickhouse_table_options(orderBy: ['order_id']),
        );
    }
}
