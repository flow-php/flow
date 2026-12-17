<?php

declare(strict_types=1);

namespace Flow\PostgreSql\Tests\Integration\Client;

use Flow\PostgreSql\Client\Exception\ConnectionException;
use Flow\PostgreSql\Client\Exception\QueryException;
use Flow\PostgreSql\QueryBuilder\Schema\ColumnDefinition;
use Flow\PostgreSql\QueryBuilder\Schema\ColumnType;
use Flow\PostgreSql\Tests\Integration\PostgreSqlTestCase;
use PHPUnit\Framework\Attributes\RequiresFunction;
use PHPUnit\Framework\Attributes\TestWith;
use RuntimeException;

use function array_fill;
use function count;
use function Flow\PostgreSql\DSL\agg_count;
use function Flow\PostgreSql\DSL\begin;
use function Flow\PostgreSql\DSL\col;
use function Flow\PostgreSql\DSL\commit;
use function Flow\PostgreSql\DSL\copy;
use function Flow\PostgreSql\DSL\create;
use function Flow\PostgreSql\DSL\func;
use function Flow\PostgreSql\DSL\insert;
use function Flow\PostgreSql\DSL\literal;
use function Flow\PostgreSql\DSL\select;
use function Flow\PostgreSql\DSL\table;
use function iterator_to_array;

#[RequiresFunction('pg_set_chunked_rows_size')]
final class PgSqlClientStreamTest extends PostgreSqlTestCase
{
    private const string MID_STREAM_ERROR = 'SELECT 1 / (g - 1500) AS v FROM generate_series(1, 3000) AS g';

    protected function setUp(): void
    {
        parent::setUp();

        $this
            ->pgsqlContext()
            ->client()
            ->execute(
                create()
                    ->temporaryTable('stream_target')
                    ->column(ColumnDefinition::create('id', ColumnType::integer())),
            );
    }

    protected function tearDown(): void
    {
        $this->pgsqlContext()->dropTypeIfExists('flow_stream_color');

        parent::tearDown();
    }

    public function test_close_during_stream_throws_not_connected_on_next_row(): void
    {
        $client = $this->pgsqlContext()->newClient();
        $stream = $client->stream(select(func('generate_series', [literal(1), literal(3000)])->as('g')));
        $stream->current();

        $client->close();

        $this->expectException(ConnectionException::class);
        $this->expectExceptionMessageIsOrContains('Not connected to PostgreSQL server');

        iterator_to_array($stream);
    }

    public function test_early_stop_after_execute_begin_keeps_transaction(): void
    {
        $client = $this->pgsqlContext()->client();
        $client->execute(begin());

        $client->stream(select(func('generate_series', [literal(1), literal(3000)])->as('g')))->current();

        $client->execute(insert()->into('stream_target')->columns('id')->values(literal(1)));
        $client->execute(commit());

        static::assertSame(1, $client->fetchScalarInt(select(agg_count())->from(table('stream_target'))));
    }

    public function test_early_stop_inside_begin_transaction_keeps_transaction(): void
    {
        $client = $this->pgsqlContext()->client();
        $client->beginTransaction();

        $client->stream(select(func('generate_series', [literal(1), literal(3000)])->as('g')))->current();

        $client->execute(insert()->into('stream_target')->columns('id')->values(literal(1)));
        $client->commit();

        static::assertSame(0, $client->getTransactionNestingLevel());
        static::assertSame(1, $client->fetchScalarInt(select(agg_count())->from(table('stream_target'))));
    }

    public function test_early_stop_outside_transaction_leaves_connection_idle(): void
    {
        $client = $this->pgsqlContext()->client();
        $rows = [];

        foreach ($client->stream(select(func('generate_series', [literal(1), literal(3000)])->as('g'))) as $row) {
            $rows[] = $row;

            break;
        }

        static::assertSame([['g' => 1]], $rows);
        static::assertSame(0, $client->getTransactionNestingLevel());
        static::assertSame(7, $client->fetchScalarInt(select(literal(7))));
    }

    public function test_failed_send_inside_transaction_keeps_transaction(): void
    {
        $client = $this->pgsqlContext()->client();
        $client->beginTransaction();

        try {
            // libpq refuses more than 65535 parameters before anything reaches the server
            iterator_to_array($client->stream(select(literal(1)), array_fill(0, 65_536, null)));

            static::fail('a send that libpq refuses must fail the stream');
        } catch (QueryException $e) {
            static::assertSame('00000', $e->error()->sqlState);
        }

        static::assertSame(1, $client->getTransactionNestingLevel());

        $client->execute(insert()->into('stream_target')->columns('id')->values(literal(1)));
        $client->commit();

        static::assertSame(1, $client->fetchScalarInt(select(agg_count())->from(table('stream_target'))));
    }

    public function test_mid_stream_error_inside_transaction_keeps_transaction(): void
    {
        $client = $this->pgsqlContext()->client();
        $client->beginTransaction();

        try {
            iterator_to_array($client->stream(self::MID_STREAM_ERROR));

            static::fail('division by zero must fail the stream');
        } catch (QueryException $e) {
            static::assertSame('22012', $e->error()->sqlState);
        }

        $client->execute(insert()->into('stream_target')->columns('id')->values(literal(1)));
        $client->commit();

        static::assertSame(1, $client->fetchScalarInt(select(agg_count())->from(table('stream_target'))));
    }

    #[TestWith(['beginTransaction'])]
    #[TestWith(['commit'])]
    #[TestWith(['execute'])]
    #[TestWith(['fetchAll'])]
    #[TestWith(['setAutoCommit'])]
    #[TestWith(['stream'])]
    #[TestWith(['wait'])]
    public function test_query_while_stream_open_throws_stream_open(string $method): void
    {
        $client = $this->pgsqlContext()->client();
        $client->beginTransaction();
        $stream = $client->stream('SELECT g FROM generate_series(1, 3000) AS g');
        $stream->current();

        try {
            match ($method) {
                'beginTransaction' => $client->beginTransaction(),
                'commit' => $client->commit(),
                'execute' => $client->execute(select(literal(1))),
                'fetchAll' => $client->fetchAll(select(literal(1))),
                'setAutoCommit' => $client->setAutoCommit(false),
                'stream' => $client->stream(select(literal(1)))->current(),
                'wait' => $client->wait(0),
                default => throw new RuntimeException('Unknown method ' . $method),
            };

            static::fail($method . '() must refuse while a stream is open');
        } catch (ConnectionException $e) {
            static::assertSame(
                'Another query is still streaming rows on this client: "SELECT g FROM generate_series(1, 3000) AS g". Iterate the stream to its end, stop the loop and release the variable that holds it, or use a second client.',
                $e->getMessage(),
            );
        }

        static::assertSame(1, $client->getTransactionNestingLevel());
        static::assertTrue($client->isAutoCommit());
        static::assertCount(3000, [...$stream]);

        $client->commit();

        static::assertSame(0, $client->getTransactionNestingLevel());
    }

    public function test_rollback_cancels_open_stream(): void
    {
        $client = $this->pgsqlContext()->client();
        $failure = new RuntimeException('callback failed');
        $stream = null;
        $thrown = null;

        try {
            $client->transaction(static function () use ($client, $failure, &$stream): void {
                $stream = $client->stream('SELECT g FROM generate_series(1, 3000) AS g');

                $stream->current();

                throw $failure;
            });
        } catch (RuntimeException $e) {
            $thrown = $e;
        }

        static::assertSame($failure, $thrown);

        unset($stream);

        static::assertSame(0, $client->getTransactionNestingLevel());
        static::assertSame(7, $client->fetchScalarInt(select(literal(7))));
    }

    public function test_stream_accepts_insert_returning(): void
    {
        static::assertSame(
            [['id' => 5], ['id' => 6]],
            iterator_to_array(
                $this
                    ->pgsqlContext()
                    ->client()
                    ->stream(
                        insert()
                            ->into('stream_target')
                            ->columns('id')
                            ->values(literal(5))
                            ->values(literal(6))
                            ->returning(col('id')),
                    ),
            ),
        );
    }

    public function test_stream_of_copy_from_stdin_throws_copy_not_supported(): void
    {
        $client = $this->pgsqlContext()->client();

        try {
            iterator_to_array($client->stream(copy()->from('stream_target')->stdin()));

            static::fail('a COPY statement must fail the stream');
        } catch (QueryException $e) {
            static::assertSame(
                'COPY ... TO STDOUT and COPY ... FROM STDIN are not supported by this client: "COPY stream_target FROM STDIN". Use pg_copy_to() or pg_copy_from() instead.',
                $e->getMessage(),
            );
        }

        static::assertSame(7, $client->fetchScalarInt(select(literal(7))));
    }

    public function test_stream_of_copy_to_stdout_throws_copy_not_supported(): void
    {
        $client = $this->pgsqlContext()->client();

        try {
            iterator_to_array($client->stream(copy()->to('stream_target')->stdout()));

            static::fail('a COPY statement must fail the stream');
        } catch (QueryException $e) {
            static::assertSame(
                'COPY ... TO STDOUT and COPY ... FROM STDIN are not supported by this client: "COPY stream_target TO STDOUT". Use pg_copy_to() or pg_copy_from() instead.',
                $e->getMessage(),
            );
        }

        static::assertSame(7, $client->fetchScalarInt(select(literal(7))));
    }

    public function test_stream_reports_mid_stream_error_after_delivered_rows(): void
    {
        $client = $this->pgsqlContext()->client();
        $rows = [];

        try {
            foreach ($client->stream(self::MID_STREAM_ERROR) as $row) {
                $rows[] = $row;
            }

            static::fail('division by zero must fail the stream');
        } catch (QueryException $e) {
            static::assertSame('22012', $e->error()->sqlState);
        }

        static::assertCount(1000, $rows);
        static::assertSame(7, $client->fetchScalarInt(select(literal(7))));
    }

    public function test_stream_sends_nothing_before_first_iteration(): void
    {
        $client = $this->pgsqlContext()->client();
        $stream = $client->stream(select(func('generate_series', [literal(1), literal(3)])->as('g')));

        static::assertSame(7, $client->fetchScalarInt(select(literal(7))));
        static::assertSame([['g' => 1], ['g' => 2], ['g' => 3]], iterator_to_array($stream));
    }

    public function test_stream_of_empty_query_throws_without_rows(): void
    {
        $client = $this->pgsqlContext()->client();

        $this->expectException(QueryException::class);
        $this->expectExceptionMessageIsOrContains(
            'Client::stream() needs a statement that returns rows, and "" returned no rows. Use execute() for it.',
        );

        iterator_to_array($client->stream(''));
    }

    public function test_stream_without_result_set_throws(): void
    {
        $client = $this->pgsqlContext()->client();

        try {
            iterator_to_array($client->stream('UPDATE stream_target SET id = 1'));

            static::fail('a statement without a result set must fail the stream');
        } catch (QueryException $e) {
            static::assertSame(
                'Client::stream() needs a statement that returns rows, and "UPDATE stream_target SET id = 1" returned no rows. Use execute() for it.',
                $e->getMessage(),
            );
        }

        static::assertSame(7, $client->fetchScalarInt(select(literal(7))));
    }

    public function test_stream_yields_rows_equal_to_fetch_all(): void
    {
        $client = $this->pgsqlContext()->client();
        $client->execute(create()->enumType('flow_stream_color')->labels('red', 'green'));
        $sql = <<<'SQL'
            SELECT
                g AS int4_value,
                g::int8 AS int8_value,
                g % 2 = 0 AS bool_value,
                g::float8 / 3 AS float8_value,
                decode(md5(g::text), 'hex') AS bytea_value,
                timestamp '2026-01-01 00:00:00' + g * interval '1 minute' AS timestamp_value,
                timetz '10:00:00+02' AS timetz_value,
                ARRAY[g, g + 1] AS int4_array,
                ARRAY['a', g::text] AS text_array,
                ARRAY['red', 'green']::flow_stream_color[] AS enum_array
            FROM generate_series(1, 2500) AS g
            ORDER BY g
            SQL;

        $streamed = iterator_to_array($client->stream($sql));

        static::assertSame(2500, count($streamed));
        static::assertSame($client->fetchAll($sql), $streamed);
    }
}
