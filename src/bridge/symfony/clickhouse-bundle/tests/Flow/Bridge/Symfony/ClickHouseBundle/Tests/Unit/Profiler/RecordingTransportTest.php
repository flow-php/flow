<?php

declare(strict_types=1);

namespace Flow\Bridge\Symfony\ClickHouseBundle\Tests\Unit\Profiler;

use Closure;
use Flow\Bridge\Symfony\ClickHouseBundle\Profiler\QueryRecorder;
use Flow\Bridge\Symfony\ClickHouseBundle\Profiler\RecordingTransport;
use Flow\ClickHouse\Client\QuerySummary;
use Flow\ClickHouse\Client\Transport;
use Flow\ClickHouse\Exception\QueryException;
use Flow\ClickHouse\Tests\Double\ScriptedTransport;
use InvalidArgumentException;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\Attributes\TestWith;
use PHPUnit\Framework\TestCase;
use RuntimeException;

use function array_column;
use function array_map;
use function count;
use function Flow\ClickHouse\DSL\clickhouse_client;
use function hrtime;
use function iterator_to_array;
use function usleep;

final class RecordingTransportTest extends TestCase
{
    private const array COLUMNS = [['name' => 'id', 'type' => 'UInt8']];

    protected ScriptedTransport $inner;

    protected QueryRecorder $recorder;

    protected RecordingTransport $transport;

    protected function setUp(): void
    {
        $this->inner = new ScriptedTransport();
        $this->recorder = new QueryRecorder();
        $this->transport = new RecordingTransport($this->inner, $this->recorder, 'reports');
    }

    public function test_is_connected_records_no_query(): void
    {
        $this->inner->connected = false;

        static::assertFalse($this->transport->isConnected());
        static::assertCount(0, $this->recorder->queries());
    }

    public function test_execute(): void
    {
        $summary = new QuerySummary('q1', 10, 100, 3, 30);
        $this->inner->willSummarize($summary);

        static::assertSame($summary, $this->transport->execute('ALTER TABLE t DELETE WHERE id = {id:UInt8}', [
            'id' => 7,
        ]));
        static::assertSame(
            [['sql' => 'ALTER TABLE t DELETE WHERE id = {id:UInt8}', 'parameters' => ['id' => 7]]],
            $this->inner->queries,
        );
        static::assertCount(1, $this->recorder->queries());

        $query = $this->recorder->queries()[0];

        static::assertSame('ALTER TABLE t DELETE WHERE id = {id:UInt8}', $query->sql);
        static::assertSame(['id' => 7], $query->parameters);
        static::assertSame(3, $query->rowCount);
        static::assertFalse($query->failed);
        static::assertNull($query->error);
        static::assertSame('reports', $query->connection);
        static::assertGreaterThan(0.0, $query->durationMs);
    }

    public function test_describe(): void
    {
        $this->inner->willDescribe(self::COLUMNS);

        static::assertSame(self::COLUMNS, $this->transport->describe('SELECT {a:UInt8} AS id', ['a' => 1]));
        static::assertCount(1, $this->recorder->queries());
        static::assertSame('SELECT {a:UInt8} AS id', $this->recorder->queries()[0]->sql);
        static::assertSame(['a' => 1], $this->recorder->queries()[0]->parameters);
        static::assertNull($this->recorder->queries()[0]->rowCount);
        static::assertFalse($this->recorder->queries()[0]->failed);
    }

    public function test_an_insert_without_a_known_row_count_has_no_row_count(): void
    {
        $this->inner->willSummarize(new QuerySummary('q1', null, null, null, null));

        $this->transport->insert('users', ['id'], [[1]]);

        static::assertNull($this->recorder->queries()[0]->rowCount);
    }

    public function test_insert_has_no_row_value(): void
    {
        $summary = new QuerySummary('q1', 0, 0, 2, 20);
        $this->inner->willSummarize($summary);

        static::assertSame($summary, $this->transport->insert('shop.users', ['id', 'na`me'], [[1, 'a'], [2, 'b']]));
        static::assertSame([[1, 'a'], [2, 'b']], $this->inner->inserts[0]['rows'] ?? null);
        static::assertCount(1, $this->recorder->queries());
        static::assertSame('INSERT INTO `shop`.`users` (`id`, `na\\`me`)', $this->recorder->queries()[0]->sql);
        static::assertSame([], $this->recorder->queries()[0]->parameters);
        static::assertSame(2, $this->recorder->queries()[0]->rowCount);
    }

    public function test_insert_with_a_refused_name_keeps_the_error_of_the_transport(): void
    {
        $error = new InvalidArgumentException('no such name');
        $this->inner->willRefuse($error);

        try {
            $this->transport->insert('a.b.c', ['id', ''], [[1, 2]]);
            static::fail('The error is lost.');
        } catch (InvalidArgumentException $e) {
            static::assertSame($error, $e);
        }

        static::assertSame('INSERT INTO a.b.c (id, )', $this->recorder->queries()[0]->sql ?? null);
        static::assertSame('no such name', $this->recorder->queries()[0]->error ?? null);
    }

    public function test_parameters_are_not_recorded(): void
    {
        static::assertSame($this->inner->parameters(), $this->transport->parameters());
        static::assertSame([], $this->recorder->queries());
    }

    /**
     * @param list<array{id: int}> $rows
     */
    #[TestWith([[]])]
    #[TestWith([[['id' => 1]]])]
    #[TestWith([[['id' => 1], ['id' => 2], ['id' => 3]]])]
    public function test_stream(array $rows): void
    {
        $this->inner->willStream(self::COLUMNS, $rows, queryId: 'q1');
        $result = $this->transport->stream('SELECT id FROM t WHERE id > {id:UInt8}', ['id' => 0]);

        static::assertSame(self::COLUMNS, $result->columns);
        static::assertSame('q1', $result->queryId);
        static::assertSame($rows, iterator_to_array($result->rows));
        static::assertCount(1, $this->recorder->queries());
        static::assertSame('SELECT id FROM t WHERE id > {id:UInt8}', $this->recorder->queries()[0]->sql);
        static::assertSame(['id' => 0], $this->recorder->queries()[0]->parameters);
        static::assertSame(count($rows), $this->recorder->queries()[0]->rowCount);
        static::assertFalse($this->recorder->queries()[0]->failed);
        static::assertSame('reports', $this->recorder->queries()[0]->connection);
    }

    public function test_columns_of_a_stream_reach_the_inner_transport(): void
    {
        $this->inner->willStream(self::COLUMNS, []);
        $this->transport->stream('SELECT id FROM t', [], self::COLUMNS);

        static::assertSame([self::COLUMNS], $this->inner->streamColumns);
    }

    public function test_stream_is_recorded_when_it_ends(): void
    {
        $this->inner->willStream(self::COLUMNS, [['id' => 1], ['id' => 2]]);
        $rows = $this->transport->stream('SELECT id FROM t')->rows;
        $rows->next();

        static::assertSame([], $this->recorder->queries());

        $rows->next();

        static::assertCount(1, $this->recorder->queries());
    }

    /**
     * @return iterable<string, array{Closure(Transport): mixed}>
     */
    public static function calls(): iterable
    {
        yield 'execute' => [static fn(Transport $transport): mixed => $transport->execute('SELECT 1')];
        yield 'describe' => [static fn(Transport $transport): mixed => $transport->describe('SELECT 1')];
        yield 'insert' => [static fn(Transport $transport): mixed => $transport->insert('t', ['id'], [[1]])];
        yield 'stream' => [static fn(Transport $transport): mixed => $transport->stream('SELECT 1')];
    }

    /**
     * @param Closure(Transport): mixed $call
     */
    #[DataProvider('calls')]
    public function test_a_failure_comes_out_unchanged(Closure $call): void
    {
        $error = new RuntimeException('the server is down');
        $this->inner->willRefuse($error);

        try {
            $call($this->transport);
            static::fail('The error is lost.');
        } catch (RuntimeException $e) {
            static::assertSame($error, $e);
        }

        static::assertCount(1, $this->recorder->queries());
        static::assertTrue($this->recorder->queries()[0]->failed);
        static::assertSame('the server is down', $this->recorder->queries()[0]->error);
        static::assertNull($this->recorder->queries()[0]->rowCount);
        static::assertSame('reports', $this->recorder->queries()[0]->connection);
        static::assertStringStartsWith(__FILE__ . ':', (string) $this->recorder->queries()[0]->caller);
    }

    /**
     * @param Closure(Transport): mixed $call
     */
    #[DataProvider('calls')]
    public function test_a_failure_without_parameters_has_no_message(Closure $call): void
    {
        $recorder = new QueryRecorder(includeParameters: false);
        $error = QueryException::refused(400, 'Code: 27. DB::Exception: Cannot parse input: secret', 'SELECT 1', 'q1');
        $this->inner->willRefuse($error);

        try {
            $call(new RecordingTransport($this->inner, $recorder, 'reports'));
            static::fail('The error is lost.');
        } catch (QueryException $e) {
            static::assertSame($error, $e);
        }

        static::assertTrue($recorder->queries()[0]->failed ?? null);
        static::assertSame(QueryException::class . ' (code 27)', $recorder->queries()[0]->error);
    }

    public function test_a_stream_that_fails_without_parameters_has_no_message(): void
    {
        $recorder = new QueryRecorder(includeParameters: false);
        $this->inner->willStream(self::COLUMNS, [['id' => 1]], new RuntimeException('secret', 5));

        try {
            iterator_to_array(new RecordingTransport($this->inner, $recorder, 'reports')->stream('SELECT 1')->rows);
            static::fail('The error is lost.');
        } catch (RuntimeException $e) {
            static::assertSame('secret', $e->getMessage());
        }

        static::assertSame(RuntimeException::class, $recorder->queries()[0]->error ?? null);
    }

    public function test_a_failure_without_a_server_code_has_only_the_class(): void
    {
        $recorder = new QueryRecorder(includeParameters: false);
        $this->inner->willRefuse(QueryException::moreThanOneStatement('SELECT 1; SELECT 2'));

        try {
            new RecordingTransport($this->inner, $recorder, 'reports')->execute('SELECT 1; SELECT 2');
            static::fail('The error is lost.');
        } catch (QueryException) {
            static::assertSame(QueryException::class, $recorder->queries()[0]->error ?? null);
        }
    }

    /**
     * @param list<array{id: int}> $rows
     */
    #[TestWith([[]])]
    #[TestWith([[['id' => 1], ['id' => 2]]])]
    public function test_a_stream_that_fails(array $rows): void
    {
        $error = new RuntimeException('cut');
        $this->inner->willStream(self::COLUMNS, $rows, $error);
        $read = [];

        try {
            foreach ($this->transport->stream('SELECT id FROM t')->rows as $row) {
                $read[] = $row;
            }

            static::fail('The error is lost.');
        } catch (RuntimeException $e) {
            static::assertSame($error, $e);
        }

        static::assertSame($rows, $read);
        static::assertCount(1, $this->recorder->queries());
        static::assertTrue($this->recorder->queries()[0]->failed);
        static::assertSame('cut', $this->recorder->queries()[0]->error);
        static::assertNull($this->recorder->queries()[0]->rowCount);
    }

    public function test_a_stream_that_is_left_after_one_row(): void
    {
        $this->inner->willStream(self::COLUMNS, [['id' => 1], ['id' => 2]]);

        foreach ($this->transport->stream('SELECT id FROM t')->rows as $row) {
            static::assertSame(['id' => 1], $row);

            break;
        }

        static::assertCount(1, $this->recorder->queries());
        static::assertSame(1, $this->recorder->queries()[0]->rowCount);
        static::assertFalse($this->recorder->queries()[0]->failed);
        static::assertSame(1, $this->inner->destroyedStreams);
    }

    public function test_a_stream_that_nobody_reads(): void
    {
        $this->inner->willStream(self::COLUMNS, [['id' => 1], ['id' => 2]]);
        $this->transport->stream('SELECT id FROM t');

        static::assertCount(1, $this->recorder->queries());
        static::assertSame(1, $this->recorder->queries()[0]->rowCount);
        static::assertFalse($this->recorder->queries()[0]->failed);
    }

    public function test_the_time_of_the_consumer_does_not_count(): void
    {
        $this->inner->willStream(self::COLUMNS, [['id' => 1], ['id' => 2]]);

        $pauses = 0;
        $startedAt = hrtime(true);

        foreach ($this->transport->stream('SELECT id FROM t')->rows as $_) {
            $pausedAt = hrtime(true);
            usleep(1_000);
            $pauses += hrtime(true) - $pausedAt;
        }

        $recorded = $this->recorder->queries()[0]->durationMs ?? null;

        static::assertGreaterThanOrEqual(0.0, $recorded);
        static::assertLessThanOrEqual((hrtime(true) - $startedAt - $pauses) / 1_000_000, $recorded);
    }

    public function test_the_caller_is_the_code_that_sent_the_query(): void
    {
        $client = clickhouse_client($this->transport);
        $this->inner
            ->willSummarize(new QuerySummary(null, 0, 0, 0, 0))
            ->willStream(self::COLUMNS, [['id' => 1]])
            ->willStream(self::COLUMNS, [['id' => 1], ['id' => 2]])
            ->willStream(self::COLUMNS, [['id' => 1]]);

        $lines = [__LINE__ + 1];
        $this->transport->execute('SELECT 1');
        $lines[] = __LINE__ + 1;
        $client->fetchAll('SELECT 1');
        $lines[] = __LINE__ + 1;
        $rows = $client->stream('SELECT 1');
        iterator_to_array($rows);
        $lines[] = __LINE__ + 1;
        $rows = $this->transport->stream('SELECT 1')->rows;
        iterator_to_array($rows);

        static::assertSame(
            array_map(static fn(int $line): string => __FILE__ . ':' . $line, $lines),
            array_column($this->recorder->queries(), 'caller'),
        );
    }
}
