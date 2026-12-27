<?php

declare(strict_types=1);

namespace Flow\ClickHouse\Tests\Unit\Migrations;

use Flow\ClickHouse\Client\QuerySummary;
use Flow\ClickHouse\Exception\QueryException;
use Flow\ClickHouse\Migrations\LoggedTransport;
use Flow\ClickHouse\Migrations\StatementLog;
use Flow\ClickHouse\Tests\Double\ScriptedTransport;
use PHPUnit\Framework\TestCase;

use function Flow\ClickHouse\DSL\clickhouse_connection_params;
use function iterator_to_array;

final class LoggedTransportTest extends TestCase
{
    public function test_is_connected_asks_the_inner_transport_and_logs_nothing(): void
    {
        $log = new StatementLog();
        $inner = new ScriptedTransport();
        $inner->connected = false;

        static::assertFalse(new LoggedTransport($inner, $log)->isConnected());
        static::assertSame([], $log->statements());
        static::assertSame([], $inner->queries);
    }

    public function test_execute_that_fails(): void
    {
        $log = new StatementLog();
        $error = QueryException::refused(404, 'Code: 60. DB::Exception: Unknown table.', 'DROP TABLE a', null);
        $transport = new LoggedTransport(new ScriptedTransport()->willRefuse($error), $log);

        try {
            $transport->execute('DROP TABLE a');
            static::fail('The error did not come out.');
        } catch (QueryException $e) {
            static::assertSame($error, $e);
        }

        static::assertSame([], $log->statements());
    }

    public function test_insert_that_fails(): void
    {
        $log = new StatementLog();
        $error = QueryException::refused(404, 'Code: 60. DB::Exception: Unknown table.', 'INSERT INTO a', null);
        $transport = new LoggedTransport(new ScriptedTransport()->willRefuse($error), $log);

        try {
            $transport->insert('a', ['id'], [[1]]);
            static::fail('The error did not come out.');
        } catch (QueryException $e) {
            static::assertSame($error, $e);
        }

        static::assertSame([], $log->statements());
    }

    public function test_parameters(): void
    {
        $parameters = clickhouse_connection_params('shop');

        static::assertSame(
            $parameters,
            new LoggedTransport(new ScriptedTransport($parameters), new StatementLog())->parameters(),
        );
    }

    public function test_columns_of_a_stream_reach_the_inner_transport(): void
    {
        $columns = [['name' => 'id', 'type' => 'UInt8']];
        $inner = new ScriptedTransport()->willStream($columns, []);

        new LoggedTransport($inner, new StatementLog())->stream('SELECT 1 AS id', [], $columns);

        static::assertSame([$columns], $inner->streamColumns);
    }

    public function test_reads_are_not_in_the_log(): void
    {
        $log = new StatementLog();
        $columns = [['name' => 'id', 'type' => 'UInt8']];
        $inner = new ScriptedTransport()
            ->willDescribe($columns)
            ->willStream($columns, [['id' => 1]]);
        $transport = new LoggedTransport($inner, $log);

        static::assertSame($columns, $transport->describe('SELECT {id:UInt8} AS id', ['id' => 1]));
        static::assertSame(
            [['id' => 1]],
            iterator_to_array($transport->stream('SELECT {id:UInt8} AS id', ['id' => 1])->rows),
        );
        static::assertSame(
            [
                ['sql' => 'SELECT {id:UInt8} AS id', 'parameters' => ['id' => 1]],
                ['sql' => 'SELECT {id:UInt8} AS id', 'parameters' => ['id' => 1]],
            ],
            $inner->queries,
        );
        static::assertSame([], $log->statements());
    }

    public function test_statements_in_their_order(): void
    {
        $log = new StatementLog();
        $executed = new QuerySummary('a', 1, 2, 3, 4);
        $inserted = new QuerySummary('b', 5, 6, 7, 8);
        $inner = new ScriptedTransport()
            ->willSummarize($executed)
            ->willSummarize($inserted);
        $transport = new LoggedTransport($inner, $log);

        static::assertSame($executed, $transport->execute('ALTER TABLE a DELETE WHERE id = {id:UInt8}', ['id' => 1]));
        static::assertSame(['ALTER TABLE a DELETE WHERE id = {id:UInt8}'], $log->statements());
        static::assertSame($inserted, $transport->insert('shop.a', ['id', 'my name'], [[1, 'x']]));
        static::assertSame(
            [
                'ALTER TABLE a DELETE WHERE id = {id:UInt8}',
                'INSERT INTO `shop`.`a` (`id`, `my name`) FORMAT JSONCompactEachRow',
            ],
            $log->statements(),
        );
        static::assertSame(
            [['sql' => 'ALTER TABLE a DELETE WHERE id = {id:UInt8}', 'parameters' => ['id' => 1]]],
            $inner->queries,
        );
        static::assertSame(
            [['table' => 'shop.a', 'columns' => ['id', 'my name'], 'rows' => [[1, 'x']]]],
            $inner->inserts,
        );
    }
}
