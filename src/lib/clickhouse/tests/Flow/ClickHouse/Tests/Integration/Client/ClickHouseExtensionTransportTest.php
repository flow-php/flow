<?php

declare(strict_types=1);

namespace Flow\ClickHouse\Tests\Integration\Client;

use ArrayIterator;
use Closure;
use DateTimeImmutable;
use Error;
use Flow\ClickHouse\Client\QuerySummary;
use Flow\ClickHouse\Exception\QueryException;
use Flow\ClickHouse\Tests\Context\NativeProxyContext;
use Flow\ClickHouse\Tests\Integration\ClickHouseTestCase;
use InvalidArgumentException;
use PHPUnit\Framework\Attributes\RequiresPhpExtension;
use PHPUnit\Framework\Attributes\TestWith;
use RuntimeException;
use stdClass;

use function array_fill;
use function bin2hex;
use function explode;
use function Flow\ClickHouse\DSL\clickhouse_client;
use function Flow\ClickHouse\DSL\clickhouse_extension_transport;
use function Flow\ClickHouse\DSL\clickhouse_native_connection_params;
use function hrtime;
use function iterator_to_array;
use function random_bytes;
use function str_replace;
use function stream_socket_get_name;
use function stream_socket_server;

use const INF;
use const NAN;

#[RequiresPhpExtension('clickhouse')]
final class ClickHouseExtensionTransportTest extends ClickHouseTestCase
{
    #[TestWith(['Int256'])]
    #[TestWith(['UInt256'])]
    #[TestWith(['Decimal(76, 2)'])]
    #[TestWith(['LowCardinality(UUID)'])]
    #[TestWith(['LowCardinality(UInt8)'])]
    #[TestWith(['Nested(a UInt8, b String)'])]
    #[TestWith(['Map(LowCardinality(String), UInt64)'])]
    #[TestWith(['Map(Date, UInt64)'])]
    #[TestWith(['Map(FixedString(3), UInt64)'])]
    #[TestWith(['Map(String, Int128)'])]
    #[TestWith(['Map(String, Bool)'])]
    #[TestWith(['Map(String, Decimal(18, 2))'])]
    #[TestWith(['Map(String, Date)'])]
    #[TestWith(['Map(String, DateTime)'])]
    #[TestWith(['Map(String, FixedString(3))'])]
    #[TestWith(['Map(String, IPv4)'])]
    #[TestWith(["Map(String, Enum8('a' = 1))"])]
    #[TestWith(['Map(String, Nullable(String))'])]
    #[TestWith(['Map(String, LowCardinality(String))'])]
    #[TestWith(['Map(String, Array(UInt8))'])]
    #[TestWith(['Map(String, Map(String, UInt8))'])]
    #[TestWith(['Map(String, Tuple(UInt8, String))'])]
    #[TestWith(['BFloat16'])]
    #[TestWith(['LineString'])]
    #[TestWith(['MultiLineString'])]
    #[TestWith(['Array(BFloat16)'])]
    public function test_a_type_that_cannot_be_read(string $type): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessageIs(
            "Column \"amount\" has ClickHouse type \"{$type}\", which the clickhouse extension does not support. Cast the column in the query, or use clickhouse_curl_transport().",
        );

        $this->transport('extension', ['allow_suspicious_low_cardinality_types' => '1'])->stream(
            "SELECT defaultValueOfTypeName('" . str_replace("'", "\\'", $type) . "') AS amount",
        );
    }

    public function test_an_insert_knows_only_the_rows_that_it_sent(): void
    {
        $this->createTable('extension_counts', 'id UInt8');
        $summary = $this->transport('extension')->insert('extension_counts', ['id'], [[1], [2], [3]]);

        static::assertEquals(new QuerySummary($summary->queryId, null, null, 3, null), $summary);
    }

    public function test_a_block_that_mixes_integer_and_text_keys_of_a_text_key_map_is_written(): void
    {
        $this->createTable(
            'extension_mixed_map_keys',
            'id UInt8, m Map(String, String), l Array(Map(String, String)), t Tuple(a Map(String, String))',
        );
        $this->transport('extension')->insert(
            'extension_mixed_map_keys',
            ['id', 'm', 'l', 't'],
            [
                [1, [0 => 'a'], [[0 => 'a']], ['a' => [0 => 'a']]],
                [2, ['b' => 'y'], [['b' => 'y']], ['a' => ['b' => 'y']]],
            ],
        );

        static::assertSame(
            [
                ['id' => 1, 'm' => [0 => 'a'], 'l' => [[0 => 'a']], 't' => ['a' => [0 => 'a']]],
                ['id' => 2, 'm' => ['b' => 'y'], 'l' => [['b' => 'y']], 't' => ['a' => ['b' => 'y']]],
            ],
            iterator_to_array($this->transport('extension')->stream(
                'SELECT id, m, l, t FROM extension_mixed_map_keys ORDER BY id',
            )->rows),
        );
    }

    public function test_an_insert_of_no_row_writes_nothing(): void
    {
        $this->createTable('extension_no_row', 'id UInt8');

        static::assertEquals([new QuerySummary(null, 0, 0, 0, 0), new QuerySummary(null, 0, 0, 0, 0)], [
            $this->transport('extension')->insert('extension_no_row', ['id'], []),
            $this->transport('extension')->insert('extension_no_row', ['id'], new ArrayIterator([])),
        ]);
    }

    public function test_an_insert_that_the_server_refuses_has_the_code_of_the_server(): void
    {
        $this->createTable('extension_constraint', 'id UInt8, CONSTRAINT small CHECK id < 5');

        try {
            $this->transport('extension')->insert('extension_constraint', ['id'], [[9]]);
            static::fail('The row was accepted.');
        } catch (QueryException $exception) {
            static::assertSame(469, $exception->getCode());
            static::assertStringContainsString('small', $exception->getMessage());
        }
    }

    public function test_a_stream_with_columns_sends_no_describe_and_casts_by_them(): void
    {
        $alias = 'given_' . bin2hex(random_bytes(4));
        $result = $this->transport('extension')->stream(
            "SELECT toUInt64(5) AS {$alias}",
            [],
            [
                ['name' => $alias, 'type' => 'UInt8'],
            ],
        );

        static::assertSame([['name' => $alias, 'type' => 'UInt8']], $result->columns);
        static::assertSame([[$alias => 5]], iterator_to_array($result->rows));
        static::assertSame(
            [[$alias => '5']],
            iterator_to_array($this->transport('extension')->stream("SELECT toUInt64(5) AS {$alias}")->rows),
        );

        $this->transport('curl')->execute('SYSTEM FLUSH LOGS');

        static::assertSame(
            [['describes' => '1']],
            iterator_to_array($this->transport('curl')->stream(
                "SELECT count() AS describes FROM system.query_log WHERE type = 'QueryFinish' AND query_kind = 'Describe' AND position(query, {alias:String}) > 0",
                ['alias' => $alias],
            )->rows),
        );
    }

    public function test_a_stream_with_columns_still_refuses_a_duplicate_name(): void
    {
        $this->expectException(QueryException::class);
        $this->expectExceptionMessageIsOrContains('"a"');

        $this->transport('extension')->stream(
            'SELECT 1 AS a',
            [],
            [
                ['name' => 'a', 'type' => 'UInt8'],
                ['name' => 'a', 'type' => 'UInt8'],
            ],
        );
    }

    public function test_an_object_without_a_text_keeps_the_error_of_php(): void
    {
        $this->createTable('extension_insert_object', 'v String');

        $this->expectException(Error::class);
        $this->expectExceptionMessageIs('Object of class stdClass could not be converted to string');

        $this->transport('extension')->insert('extension_insert_object', ['v'], [[new stdClass()]]);
    }

    public function test_a_decimal_without_a_fraction_is_read_as_text(): void
    {
        static::assertSame(
            [['amount' => '12']],
            iterator_to_array($this->transport('extension')->stream("SELECT toDecimal64('12', 0) AS amount")->rows),
        );
    }

    #[TestWith(["'a'::Dynamic", 'Dynamic'])]
    #[TestWith(['[(1, 2)]::Geometry', 'Geometry'])]
    #[TestWith(['1::Variant(UInt8, String)', 'Variant(String, UInt8)'])]
    public function test_a_value_of_a_type_that_cannot_be_read(string $expression, string $type): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessageIs(
            "Column \"amount\" has ClickHouse type \"{$type}\", which the clickhouse extension does not support. Cast the column in the query, or use clickhouse_curl_transport().",
        );

        $this->transport('extension')->stream("SELECT {$expression} AS amount");
    }

    #[TestWith(['MultiLineString', 'does not support'])]
    #[TestWith(['BFloat16', 'does not support'])]
    #[TestWith(['Int256', 'does not support'])]
    #[TestWith(['UInt256', 'does not support'])]
    #[TestWith(['Decimal(76, 2)', 'does not support'])]
    #[TestWith(['LowCardinality(UUID)', 'does not support'])]
    #[TestWith(['LowCardinality(UInt8)', 'does not support'])]
    #[TestWith(['Nested(a UInt8, b String)', 'does not support'])]
    #[TestWith(['Map(Date, UInt64)', 'does not support'])]
    #[TestWith(['Map(String, Decimal(18, 2))', 'does not support'])]
    #[TestWith(['Map(String, Bool)', 'does not support'])]
    #[TestWith(['Map(String, Nullable(String))', 'does not support'])]
    #[TestWith(['Map(String, Array(UInt8))', 'does not support'])]
    #[TestWith(['Array(Array(UInt8))', 'cannot write'])]
    public function test_a_type_that_cannot_be_written(string $type, string $reason): void
    {
        $this->transport = $this->transport('curl', [
            'allow_suspicious_low_cardinality_types' => '1',
            'flatten_nested' => '0',
        ]);
        $this->createTable('extension_refused', "amount {$type}");

        try {
            $this->transport('extension')->insert('extension_refused', ['amount'], [[[]]]);
            static::fail('The type was accepted.');
        } catch (InvalidArgumentException $exception) {
            static::assertSame(
                "Column \"amount\" has ClickHouse type \"{$type}\", which the clickhouse extension {$reason}. Use clickhouse_curl_transport().",
                $exception->getMessage(),
            );
        }

        static::assertSame(
            [['n' => '0']],
            iterator_to_array($this->transport->stream('SELECT count() AS n FROM extension_refused')->rows),
        );
    }

    public function test_connect_timeout_of_the_connection_settings_limits_the_connect(): void
    {
        $start = hrtime(true);

        try {
            clickhouse_extension_transport(clickhouse_native_connection_params(
                'flow',
                '10.255.255.1',
                port: 9000,
            )->withSettings([
                'connect_timeout' => '0.2',
            ]))
                ->describe('SELECT 1');
            static::fail('An address that does not answer gave a result.');
        } catch (QueryException $exception) {
            static::assertStringContainsString(
                'Cannot connect to ClickHouse at 10.255.255.1:9000',
                $exception->getMessage(),
            );
        }

        static::assertLessThan(2.0, (hrtime(true) - $start) / 1e9, 'The default of the extension is 5 seconds.');
    }

    #[TestWith([NAN])]
    #[TestWith([INF])]
    #[TestWith([-INF])]
    #[TestWith(['nan'])]
    #[TestWith(['-inf'])]
    public function test_nan_and_infinite_cannot_be_written(float|string $value): void
    {
        $this->createTable('extension_infinite', 'ratio Float64');

        try {
            $this->transport('extension')->insert('extension_infinite', ['ratio'], [[1.5], [$value]]);
            static::fail('The value was accepted.');
        } catch (InvalidArgumentException $exception) {
            static::assertSame(
                'Column "ratio" has NaN or an infinite value, which the clickhouse extension cannot write. Use clickhouse_curl_transport() and pass the text \'nan\', \'inf\' or \'-inf\'.',
                $exception->getMessage(),
            );
        }

        static::assertSame(
            [['n' => '0']],
            iterator_to_array($this->transport->stream('SELECT count() AS n FROM extension_infinite')->rows),
        );
    }

    #[TestWith(['SHOW TABLES', 'SHOW'])]
    #[TestWith(['EXISTS TABLE system.one', 'EXISTS'])]
    #[TestWith(['CHECK TABLE system.one', 'CHECK'])]
    #[TestWith(['show databases', 'SHOW'])]
    public function test_a_read_without_column_types_is_refused_before_the_request(string $sql, string $keyword): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessageIsOrContains(
            "The clickhouse extension cannot read the result of the statement {$keyword}: its native protocol gives no column types for it. "
            . 'Read the same from a system table with SELECT (for example system.tables or system.columns), or use clickhouse_curl_transport().',
        );

        $this->transport('extension')->stream($sql);
    }

    #[TestWith(['1850-01-02'])]
    #[TestWith(['2300-01-01'])]
    public function test_a_date32_outside_the_range_of_the_extension_is_refused(string $date): void
    {
        $this->createTable('extension_date32', 'day Date32');

        try {
            $this->transport('extension')->insert('extension_date32', ['day'], [['2026-01-01'], [$date]]);
            static::fail('The value was accepted.');
        } catch (InvalidArgumentException $exception) {
            static::assertSame(
                "Column \"day\" has the date {$date}, and the clickhouse extension writes a Date32 only from 1900-01-01 to 2299-12-31. Use clickhouse_curl_transport().",
                $exception->getMessage(),
            );
        }

        static::assertSame(
            [['n' => '0']],
            iterator_to_array($this->transport->stream('SELECT count() AS n FROM extension_date32')->rows),
        );
    }

    public function test_a_null_for_a_nullable_tuple_is_refused(): void
    {
        $this->transport = $this->transport('extension', ['enable_nullable_tuple_type' => '1']);
        $this->tables[] = 'extension_nullable_tuple';
        $this->transport->execute('DROP TABLE IF EXISTS extension_nullable_tuple');
        $this->transport->execute(
            'CREATE TABLE extension_nullable_tuple (v Nullable(Tuple(a Int32))) ENGINE = MergeTree ORDER BY tuple()',
        );

        try {
            $this->transport->insert('extension_nullable_tuple', ['v'], [[['a' => 1]], [null]]);
            static::fail('The value was accepted.');
        } catch (InvalidArgumentException $exception) {
            static::assertSame(
                'Column "v" has a NULL for the type Nullable(Tuple(a Int32)), which the clickhouse extension cannot write. Use clickhouse_curl_transport().',
                $exception->getMessage(),
            );
        }

        static::assertSame(
            [['n' => '0']],
            iterator_to_array($this->transport->stream('SELECT count() AS n FROM extension_nullable_tuple')->rows),
        );
    }

    public function test_a_describe_result_with_a_column_that_is_no_text_is_refused(): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessageIsOrContains(
            'The clickhouse extension cannot read the result of the statement DESCRIBE: its native protocol gives no column types for it.',
        );

        $this->transport('extension')->stream('DESCRIBE TABLE system.one SETTINGS describe_include_subcolumns = 1');
    }

    public function test_max_execution_time_of_the_connection_settings_limits_the_wait_for_the_server(): void
    {
        $start = hrtime(true);

        try {
            iterator_to_array($this->transport('extension', ['max_execution_time' => '0.2'])->stream(
                'SELECT sleep(1) AS s',
            )->rows);
            static::fail('The query was not stopped.');
        } catch (QueryException $exception) {
            static::assertLessThan(0.9, (hrtime(true) - $start) / 1e9);
            static::assertStringStartsWith('The clickhouse extension stopped the query: ', $exception->getMessage());
            static::assertStringNotContainsString('Cannot connect', $exception->getMessage());
        }
    }

    public function test_a_connection_lost_during_a_read_says_how_many_rows_were_read(): void
    {
        $proxy = new NativeProxyContext();
        $rows = 0;

        try {
            $stream = clickhouse_extension_transport($proxy->closingAt(
                'no statement has this text',
                $this->transport('extension')->parameters(),
            ))
                ->stream('SELECT randomString(1000) AS s FROM numbers(100000) SETTINGS max_block_size = 1000')->rows;

            foreach ($stream as $_) {
                if (++$rows === 1) {
                    $proxy->stop();
                }
            }

            static::fail('The read passed a closed connection.');
        } catch (QueryException $exception) {
            static::assertGreaterThan(0, $rows);
            static::assertStringStartsWith(
                "The clickhouse extension stopped the query after {$rows} rows: ",
                $exception->getMessage(),
            );
            static::assertStringContainsString(
                '. The result is not complete. Check that the server runs, then read again. Query: SELECT randomString',
                $exception->getMessage(),
            );
        } finally {
            $proxy->stop();
        }
    }

    public function test_a_connection_lost_during_an_insert_is_no_refused_value(): void
    {
        $this->createTable('extension_lost', 'id UInt8');
        $proxy = new NativeProxyContext();

        try {
            clickhouse_extension_transport($proxy->closingAt(
                'INSERT INTO',
                $this->transport('extension')->parameters(),
            ))
                ->insert('extension_lost', ['id'], [[1]]);
            static::fail('The insert passed a closed connection.');
        } catch (QueryException $exception) {
            static::assertStringStartsWith(
                'The clickhouse extension stopped the query: unexpected eof.',
                $exception->getMessage(),
            );
            static::assertStringNotContainsString('refused the value', $exception->getMessage());
        } finally {
            $proxy->stop();
        }
    }

    #[TestWith(["Enum8('a' = 1)", 'zzz', "Enum value 'zzz' is not declared"])]
    #[TestWith(['Point', 'x', 'Point must be a PHP array of 2 numbers'])]
    #[TestWith(['Polygon', [[1]], 'Point must be a PHP array of 2 numbers'])]
    #[TestWith(['IPv4', 'nope', 'Invalid IPv4 address: nope'])]
    public function test_a_refusal_that_names_no_type_of_the_table_is_a_refused_value(
        string $type,
        mixed $value,
        string $refusal,
    ): void {
        $this->createTable('extension_refusal', "the_col {$type}, id UInt8");
        $transport = $this->transport('extension');

        try {
            $transport->insert('extension_refusal', ['the_col', 'id'], [[$value, 1]]);
            static::fail('The value was accepted.');
        } catch (QueryException $exception) {
            static::assertStringContainsString(
                "{$refusal}. The clickhouse extension refused the value before it sent a row.",
                $exception->getMessage(),
            );
        }

        static::assertSame(1, $transport->insert('extension_refusal', ['id'], [[1]])->writtenRows);
    }

    public function test_rows_of_a_statement_without_column_types_are_refused(): void
    {
        $this->createTable('extension_backup', 'id UInt8');

        try {
            $this->transport('extension')->stream('BACKUP TABLE extension_backup TO Null');
            static::fail('The rows were read.');
        } catch (InvalidArgumentException $exception) {
            static::assertStringStartsWith(
                'The clickhouse extension cannot read the result of the statement BACKUP: its native protocol gives no column types for it.',
                $exception->getMessage(),
            );
        }
    }

    public function test_receive_timeout_of_the_connection_settings_limits_the_wait_for_an_answer(): void
    {
        $proxy = new NativeProxyContext();
        $start = hrtime(true);

        try {
            clickhouse_extension_transport(
                $proxy->neverAnswering(
                    $this->transport('extension', [
                        'receive_timeout' => '0.3',
                    ])->parameters(),
                ),
            )
                ->stream('SELECT 1');
            static::fail('The silent server answered.');
        } catch (QueryException $exception) {
            static::assertLessThan(2.0, (hrtime(true) - $start) / 1e9);
            static::assertStringContainsString('read timed out', $exception->getMessage());
        } finally {
            $proxy->stop();
        }
    }

    public function test_send_timeout_of_the_connection_settings_limits_the_wait_for_a_server_that_reads_no_data(): void
    {
        $this->createTable('extension_stalled', 'body String');
        $proxy = new NativeProxyContext();
        $start = hrtime(true);

        try {
            clickhouse_extension_transport($proxy->neverReadingTheDataAfter(
                'INSERT INTO',
                $this->transport('extension', ['send_timeout' => '0.3'])->parameters(),
            ))
                ->insert('extension_stalled', ['body'], array_fill(0, 24, [random_bytes(1_000_000)]));
            static::fail('The insert passed a server that reads no data.');
        } catch (QueryException $exception) {
            static::assertLessThan(3.0, (hrtime(true) - $start) / 1e9);
            static::assertStringStartsWith(
                'The clickhouse extension stopped the query: write timed out.',
                $exception->getMessage(),
            );
        } finally {
            $proxy->stop();
        }
    }

    public function test_a_statement_with_inline_data_is_refused_before_the_request(): void
    {
        $this->createTable('extension_inline', 'id UInt8');

        try {
            $this->transport('extension')->execute('INSERT INTO extension_inline FORMAT TabSeparated 1');
            static::fail('The statement was accepted.');
        } catch (InvalidArgumentException $exception) {
            static::assertStringContainsString('FORMAT', $exception->getMessage());
        }

        static::assertSame(
            [['n' => '0']],
            iterator_to_array($this->transport->stream('SELECT count() AS n FROM extension_inline')->rows),
        );
    }

    public function test_an_insert_during_a_stream(): void
    {
        $this->createTable('extension_during', 'id UInt8');
        $transport = $this->transport('extension');
        $read = [];

        foreach ($transport->stream('SELECT toUInt8(number) AS id FROM numbers(3)')->rows as $row) {
            $read[] = $row['id'];
            $transport->insert('extension_during', ['id'], [[$row['id']]]);
        }

        static::assertSame([0, 1, 2], $read);
        static::assertSame(
            [['id' => 0], ['id' => 1], ['id' => 2]],
            iterator_to_array($transport->stream('SELECT id FROM extension_during ORDER BY id')->rows),
        );
    }

    public function test_a_stream_left_after_one_row_gives_its_connection_back(): void
    {
        $transport = $this->transport('extension');
        $port = '(SELECT port FROM system.processes WHERE query_id = queryID()) AS port';
        $rows = $transport->stream("SELECT {$port} FROM numbers(1000000)")->rows;
        $first = $rows->current();
        unset($rows);

        static::assertGreaterThan(0, $first['port']);
        static::assertSame([$first], iterator_to_array($transport->stream("SELECT {$port}")->rows));
    }

    public function test_the_http_port_as_the_port(): void
    {
        $http = $this->transport->parameters();
        $parameters = clickhouse_native_connection_params(
            $http->database(),
            $http->host(),
            $http->port(),
            $http->user(),
            $http->password(),
        );

        try {
            clickhouse_extension_transport($parameters)->execute('SELECT 1');
            static::fail('The HTTP port was accepted.');
        } catch (QueryException $exception) {
            static::assertSame(0, $exception->getCode());
            static::assertStringStartsWith(
                "Cannot connect to ClickHouse at {$parameters->host()}:{$parameters->port()}: ",
                $exception->getMessage(),
            );
            static::assertStringEndsWith(
                '. Check the host and use the native port (9000 by default), not the HTTP port. Query: SELECT 1',
                $exception->getMessage(),
            );
        }
    }

    public function test_is_connected_throws_the_error_of_the_server_for_an_unknown_database(): void
    {
        $native = $this->transport('extension')->parameters();

        try {
            clickhouse_client(clickhouse_extension_transport(clickhouse_native_connection_params(
                'flow_no_such_database',
                $native->host(),
                $native->port(),
                $native->user(),
                $native->password(),
            )))->isConnected();
            static::fail('An unknown database was accepted.');
        } catch (QueryException $exception) {
            static::assertSame(81, $exception->getCode());
            static::assertStringNotContainsString('DB::Exception: ', $exception->getMessage());
        }
    }

    public function test_is_connected_throws_the_error_of_the_server_for_a_wrong_password(): void
    {
        $native = $this->transport('extension')->parameters();

        try {
            clickhouse_client(clickhouse_extension_transport(clickhouse_native_connection_params(
                $native->database(),
                $native->host(),
                $native->port(),
                $native->user(),
                'not the password',
            )))->isConnected();
            static::fail('A wrong password was accepted.');
        } catch (QueryException $exception) {
            static::assertSame(516, $exception->getCode());
        }
    }

    public function test_is_connected_is_false_for_a_closed_port(): void
    {
        $native = $this->transport('extension')->parameters();

        static::assertFalse(
            clickhouse_client(clickhouse_extension_transport(clickhouse_native_connection_params(
                $native->database(),
                $native->host(),
                1,
                $native->user(),
                $native->password(),
            )))->isConnected(),
        );
    }

    public function test_describe_gives_the_type_of_a_tuple_on_one_line(): void
    {
        static::assertSame(
            [['name' => 't', 'type' => 'Tuple(a UInt8, b String)']],
            $this->transport('extension')->describe("SELECT CAST((1, {s:String}), 'Tuple(a UInt8, b String)') AS t", [
                's' => 'x',
            ]),
        );
    }

    public function test_an_insert_sends_its_blocks_while_the_rows_are_read(): void
    {
        $this->createTable('extension_streamed', 'id UInt32');
        $observer = $this->client('curl');
        $count = 20_001;
        $running = 0;
        /** @var Closure(): iterable<list<mixed>> $rows */
        $rows = static function () use ($observer, $count, &$running): iterable {
            for ($id = 1; $id <= $count; $id++) {
                if ($id === $count) {
                    $running = $observer->fetchScalarInt(
                        "SELECT count() FROM system.processes WHERE query_kind = 'Insert' AND query LIKE '%extension_streamed%'",
                    );
                }

                yield [$id];
            }
        };

        $summary = $this->transport('extension')->insert('extension_streamed', ['id'], $rows());

        static::assertSame(1, $running);
        static::assertSame($count, $summary->writtenRows);
        static::assertSame($count, $observer->fetchScalarInt('SELECT uniqExact(id) FROM extension_streamed'));
    }

    public function test_a_value_refused_in_a_later_block_leaves_the_blocks_before_it(): void
    {
        $this->createTable('extension_refused_block', 'id UInt32, v String');
        $client = $this->client('extension');
        $sent = 20_000;
        /** @var Closure(): iterable<list<mixed>> $rows */
        $rows = static function () use ($sent): iterable {
            for ($id = 1; $id <= $sent; $id++) {
                yield [$id, 'a'];
            }

            yield [$sent + 1, new DateTimeImmutable('2027-01-04 12:00:00')];
        };

        try {
            $client->insert('extension_refused_block', ['id', 'v'], $rows());
            static::fail('The date object was accepted.');
        } catch (InvalidArgumentException $exception) {
            static::assertStringStartsWith(
                'Row '
                . ($sent + 1)
                . ' for ClickHouse table "extension_refused_block" has a date object in column "v" of type String',
                $exception->getMessage(),
            );
        }

        static::assertSame($sent, $client->fetchScalarInt('SELECT count() FROM extension_refused_block'));
    }

    public function test_an_insert_works_after_the_extension_refused_a_value_in_a_later_block(): void
    {
        $this->createTable('extension_refused_value_block', 'id UInt32');
        $client = $this->client('extension');
        /** @var Closure(): iterable<list<mixed>> $rows */
        $rows = static function (): iterable {
            for ($id = 1; $id <= 20_000; $id++) {
                yield [$id];
            }

            yield ['not a number'];
        };

        try {
            $client->insert('extension_refused_value_block', ['id'], $rows());
            static::fail('The text was accepted as a number.');
        } catch (QueryException $exception) {
            static::assertStringContainsString(
                'The clickhouse extension refused the value. The 20000 rows of the blocks before it are stored.',
                $exception->getMessage(),
            );
        }

        static::assertSame(20_000, $client->fetchScalarInt('SELECT count() FROM extension_refused_value_block'));

        $client->insert('extension_refused_value_block', ['id'], [[30_001], [30_002]]);

        static::assertSame(20_002, $client->fetchScalarInt('SELECT uniqExact(id) FROM extension_refused_value_block'));
    }

    public function test_is_connected_is_false_within_the_connect_timeout_for_a_server_that_never_answers(): void
    {
        $silent = stream_socket_server('tcp://127.0.0.1:0');
        static::assertIsResource($silent);
        $start = hrtime(true);

        static::assertFalse(
            clickhouse_extension_transport(clickhouse_native_connection_params(
                'flow',
                '127.0.0.1',
                (int) explode(':', (string) stream_socket_get_name($silent, false))[1],
            )->withSettings(['connect_timeout' => '0.2']))->isConnected(),
        );
        static::assertLessThan(2.0, (hrtime(true) - $start) / 1e9);
    }

    public function test_a_refusal_of_a_bool_in_a_later_block_says_how_many_rows_are_stored(): void
    {
        $this->createTable('extension_refused_bool_block', 'id UInt32');
        $client = $this->client('extension');
        /** @var Closure(): iterable<list<mixed>> $rows */
        $rows = static function (): iterable {
            for ($id = 1; $id <= 20_000; $id++) {
                yield [$id];
            }

            yield [true];
        };

        try {
            $client->insert('extension_refused_bool_block', ['id'], $rows());
            static::fail('The bool was accepted as a number.');
        } catch (QueryException $exception) {
            static::assertSame(
                'Column "id": a bool is no number of this column. The clickhouse extension refused the value. The 20000 rows of the blocks before it are stored.',
                $exception->getMessage(),
            );
        }

        static::assertSame(20_000, $client->fetchScalarInt('SELECT count() FROM extension_refused_bool_block'));
    }

    public function test_an_insert_names_the_type_of_a_tuple_on_one_line(): void
    {
        $this->createTable('extension_tuple_type', 'v Array(Array(Tuple(a UInt8, b String)))');

        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessageIs(
            'Column "v" has ClickHouse type "Array(Array(Tuple(a UInt8, b String)))", which the clickhouse extension cannot write. Use clickhouse_curl_transport().',
        );

        $this->transport('extension')->insert('extension_tuple_type', ['v'], [[[]]]);
    }

    public function test_is_connected_without_a_connect_timeout_setting(): void
    {
        static::assertTrue($this->transport('extension')->isConnected());
    }

    public function test_an_exception_of_the_consumer_comes_out_unchanged(): void
    {
        $transport = $this->transport('extension');
        $thrown = new RuntimeException('The consumer stopped.');

        try {
            foreach ($transport->stream('SELECT number FROM numbers(1000000)')->rows as $_row) {
                throw $thrown;
            }

            static::fail('The exception was lost.');
        } catch (RuntimeException $caught) {
            static::assertSame($thrown, $caught);
        }

        static::assertSame([['1' => 1]], iterator_to_array($transport->stream('SELECT 1')->rows));
    }
}
