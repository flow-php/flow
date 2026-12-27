<?php

declare(strict_types=1);

namespace Flow\ClickHouse\Tests\Unit\Migrations;

use Flow\ClickHouse\Client\QuerySummary;
use Flow\ClickHouse\Exception\QueryException;
use Flow\ClickHouse\Migrations\ReadOnlyTransport;
use Flow\ClickHouse\Migrations\StatementLog;
use Flow\ClickHouse\Tests\Double\ScriptedTransport;
use InvalidArgumentException;
use PHPUnit\Framework\Attributes\TestWith;
use PHPUnit\Framework\TestCase;

use function Flow\ClickHouse\DSL\clickhouse_client;
use function Flow\ClickHouse\DSL\clickhouse_connection_params;
use function iterator_to_array;

final class ReadOnlyTransportTest extends TestCase
{
    private const array TREE = [['explain' => 'AlterQuery  a'], ['explain' => ' ExpressionList'], ['explain' => '  x']];

    public function test_is_connected_asks_the_inner_transport_and_logs_nothing(): void
    {
        $log = new StatementLog();
        $inner = new ScriptedTransport();
        $inner->connected = false;

        static::assertFalse(new ReadOnlyTransport($inner, $log)->isConnected());
        static::assertSame([], $log->statements());
        static::assertSame([], $inner->queries);
    }

    public function test_execute_lets_the_server_parse_the_statement(): void
    {
        $log = new StatementLog();
        $inner = new ScriptedTransport()->willStream([['name' => 'explain', 'type' => 'String']], self::TREE);

        static::assertEquals(
            new QuerySummary(null, 0, 0, 0, 0),
            new ReadOnlyTransport($inner, $log)->execute('ALTER TABLE a DELETE WHERE id = {id:UInt8}', ['id' => 1]),
        );
        static::assertSame(['stream'], $inner->calls);
        static::assertSame(
            [['sql' => 'EXPLAIN AST ALTER TABLE a DELETE WHERE id = {id:UInt8}', 'parameters' => ['id' => 1]]],
            $inner->queries,
        );
        static::assertSame(3, $inner->readRows);
        static::assertSame(0, $inner->destroyedStreams);
        static::assertSame(['ALTER TABLE a DELETE WHERE id = {id:UInt8}'], $log->statements());
    }

    public function test_error_at_the_end_of_the_answer(): void
    {
        $log = new StatementLog();
        $error = QueryException::refused(400, 'Code: 62. DB::Exception: Syntax error.', 'ALTER', null);
        $transport = new ReadOnlyTransport(
            new ScriptedTransport()->willStream([['name' => 'explain', 'type' => 'String']], self::TREE, $error),
            $log,
        );

        try {
            $transport->execute('ALTER TABLE a');
            static::fail('The error did not come out.');
        } catch (QueryException $e) {
            static::assertSame($error, $e);
        }

        static::assertSame([], $log->statements());
    }

    public function test_insert_sends_nothing(): void
    {
        $log = new StatementLog();
        $inner = new ScriptedTransport();

        static::assertEquals(
            new QuerySummary(null, 0, 0, 0, 0),
            new ReadOnlyTransport($inner, $log)->insert('shop.a', ['id', 'my name'], [[1, 'x']]),
        );
        static::assertSame([], $inner->calls);
        static::assertSame(['INSERT INTO `shop`.`a` (`id`, `my name`) FORMAT JSONCompactEachRow'], $log->statements());
    }

    #[TestWith(['a.b.c', 'id', '"a.b.c" is not a ClickHouse table name. Use "table" or "database.table".'])]
    #[TestWith([
        'a',
        '',
        'Column name "" cannot be written to ClickHouse table "a". Rename the column before the load.',
    ])]
    public function test_insert_with_a_bad_name(string $table, string $column, string $message): void
    {
        $log = new StatementLog();

        try {
            new ReadOnlyTransport(new ScriptedTransport(), $log)->insert($table, [$column], [[1]]);
            static::fail('The name was not refused.');
        } catch (InvalidArgumentException $e) {
            static::assertSame($message, $e->getMessage());
        }

        static::assertSame([], $log->statements());
    }

    public function test_parameters(): void
    {
        $parameters = clickhouse_connection_params('shop');

        static::assertSame(
            $parameters,
            new ReadOnlyTransport(new ScriptedTransport($parameters), new StatementLog())->parameters(),
        );
    }

    public function test_columns_of_a_stream_reach_the_inner_transport(): void
    {
        $columns = [['name' => 'id', 'type' => 'UInt8']];
        $inner = new ScriptedTransport()->willStream($columns, []);

        new ReadOnlyTransport($inner, new StatementLog())->stream('SELECT 1 AS id', [], $columns);

        static::assertSame([$columns], $inner->streamColumns);
    }

    public function test_reads_go_through(): void
    {
        $log = new StatementLog();
        $columns = [['name' => 'id', 'type' => 'UInt8']];
        $inner = new ScriptedTransport()
            ->willDescribe($columns)
            ->willStream($columns, [['id' => 1]]);
        $transport = new ReadOnlyTransport($inner, $log);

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

    public function test_second_statement_is_refused_by_the_client(): void
    {
        $log = new StatementLog();
        $inner = new ScriptedTransport();
        $sql = 'INSERT INTO a VALUES (1); DROP TABLE a';

        try {
            clickhouse_client(new ReadOnlyTransport($inner, $log))->execute($sql);
            static::fail('The second statement was not refused.');
        } catch (QueryException $e) {
            static::assertSame(QueryException::moreThanOneStatement($sql)->getMessage(), $e->getMessage());
        }

        static::assertSame([], $inner->calls);
        static::assertSame([], $log->statements());
    }
}
