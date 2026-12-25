<?php

declare(strict_types=1);

namespace Flow\ClickHouse\Tests\Integration\Client\Telemetry;

use Flow\ClickHouse\Client\Telemetry\TraceableTransport;
use Flow\ClickHouse\Tests\Context\TelemetryContext;
use Flow\ClickHouse\Tests\Integration\ClickHouseTestCase;

use function Flow\ClickHouse\DSL\clickhouse_client;
use function Flow\ClickHouse\DSL\traceable_clickhouse_client;
use function iterator_to_array;

final class TraceableTransportTest extends ClickHouseTestCase
{
    public function test_insert_and_stream(): void
    {
        $telemetry = new TelemetryContext();
        $this->createTable('telemetry_users', 'id UInt8');
        $client = traceable_clickhouse_client(clickhouse_client($this->transport), $telemetry->config());
        $summary = $client->insert('telemetry_users', ['id'], [[1], [2], [3]]);

        static::assertCount(3, $client->fetchAll('SELECT id FROM telemetry_users'));
        static::assertCount(2, $telemetry->spans());

        [$insert, $stream] = $telemetry->spans();

        static::assertSame('INSERT telemetry_users', $insert->name());
        static::assertSame(3, $insert->attributes()['flow.db.response.written_rows']);
        static::assertNotEmpty($insert->attributes()['flow.db.query.id']);
        static::assertSame($summary->queryId, $insert->attributes()['flow.db.query.id']);
        static::assertSame('SELECT', $stream->name());
        static::assertSame(3, $stream->attributes()['db.response.returned_rows']);
    }

    public function test_query_id_of_a_stream(): void
    {
        $telemetry = new TelemetryContext();
        $result = new TraceableTransport($this->transport, $telemetry->config())->stream('SELECT queryID() AS id');

        static::assertNotEmpty($result->queryId);
        static::assertSame([['id' => $result->queryId]], iterator_to_array($result->rows));
        static::assertSame($result->queryId, $telemetry->spans()[0]->attributes()['flow.db.query.id']);
    }
}
