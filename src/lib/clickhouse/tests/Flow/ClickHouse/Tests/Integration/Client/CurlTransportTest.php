<?php

declare(strict_types=1);

namespace Flow\ClickHouse\Tests\Integration\Client;

use Closure;
use DateTimeImmutable;
use Flow\ClickHouse\Client\ParameterText;
use Flow\ClickHouse\Exception\QueryException;
use Flow\ClickHouse\Tests\Integration\ClickHouseTestCase;
use InvalidArgumentException;
use PHPUnit\Framework\Attributes\TestWith;
use ReflectionClassConstant;

use function array_column;
use function array_map;
use function array_values;
use function Flow\ClickHouse\DSL\clickhouse_connection_dsn;
use function Flow\ClickHouse\DSL\clickhouse_curl_options;
use function Flow\ClickHouse\DSL\clickhouse_curl_transport;
use function hrtime;
use function iterator_to_array;
use function str_repeat;
use function stream_socket_get_name;
use function stream_socket_server;
use function usleep;

use const NAN;

final class CurlTransportTest extends ClickHouseTestCase
{
    public function test_a_string_that_is_not_utf8(): void
    {
        $rows = $this->transport->stream("SELECT arrayJoin(['a', unhex('FF')]) AS v")->rows;

        static::assertSame(['v' => 'a'], $rows->current());

        try {
            $rows->next();
            static::fail('The string was accepted.');
        } catch (QueryException $exception) {
            static::assertStringStartsWith(
                'Row 2 has a String that is not UTF-8. Select it as hex(<column>).',
                $exception->getMessage(),
            );
            static::assertNotNull($exception->queryId);
        }
    }

    public function test_a_column_name_that_is_not_utf8(): void
    {
        try {
            $this->transport->stream("SELECT 1 AS `a\xFF`");
            static::fail('The column name was accepted.');
        } catch (QueryException $exception) {
            static::assertStringStartsWith(
                'The result has a column name that is not UTF-8. Give the column a name with AS.',
                $exception->getMessage(),
            );
            static::assertNotNull($exception->queryId);
        }
    }

    public function test_compressed_response(): void
    {
        static::assertCount(
            1000,
            iterator_to_array(clickhouse_curl_transport(
                $this->transport->parameters(),
                clickhouse_curl_options()->withCompression(),
            )->stream('SELECT number FROM numbers(1000)')->rows),
        );
    }

    public function test_an_empty_map_of_a_simple_aggregate_function_column_is_stored(): void
    {
        $this->createTable('curl_empty_map', 'id UInt8, m SimpleAggregateFunction(anyLast, Map(String, Int64))');
        $transport = $this->transport('curl');

        $transport->insert('curl_empty_map', ['id', 'm'], [[1, []], [2, ['a' => 1]]]);

        static::assertSame(
            [['id' => 1, 'n' => 0], ['id' => 2, 'n' => 1]],
            iterator_to_array(
                $transport->stream('SELECT id, toUInt8(length(mapKeys(m))) AS n FROM curl_empty_map ORDER BY id')->rows,
                false,
            ),
        );
    }

    public function test_is_connected_is_false_within_the_connect_timeout_for_a_server_that_never_answers(): void
    {
        $silent = stream_socket_server('tcp://127.0.0.1:0');
        static::assertIsResource($silent);
        $start = hrtime(true);

        static::assertFalse(
            clickhouse_curl_transport(
                clickhouse_connection_dsn('http://' . (string) stream_socket_get_name($silent, false) . '/flow'),
                clickhouse_curl_options()->withConnectTimeout(500),
            )->isConnected(),
        );
        static::assertLessThan(2.0, (hrtime(true) - $start) / 1e9);
    }

    public function test_insert_sends_rows_while_it_reads_them(): void
    {
        $this->createTable('curl_streamed', 'id UInt32, label String');
        $client = $this->client('curl');
        $running = 0;
        /** @var Closure(): iterable<list<mixed>> $rows */
        $rows = static function () use ($client, &$running): iterable {
            for ($id = 1; $id <= 50_000; $id++) {
                if ($id === 40_000) {
                    for ($attempt = 0; $attempt < 50 && $running === 0; $attempt++) {
                        usleep(10_000);
                        $running = $client->fetchScalarInt(
                            "SELECT count() FROM system.processes WHERE query LIKE 'INSERT INTO %curl_streamed%'",
                        );
                    }
                }

                yield [$id, 'label of the row'];
            }
        };

        static::assertSame(50_000, $this->transport->insert('curl_streamed', ['id', 'label'], $rows())->writtenRows);
        static::assertSame(1, $running);
        static::assertSame(50_000, $client->fetchScalarInt('SELECT uniqExact(id) FROM curl_streamed'));
    }

    public function test_insert_of_rows_longer_than_one_read(): void
    {
        $this->createTable('curl_long_rows', 'id UInt8, v String');
        $long = str_repeat('0123456789', 30_000);
        $rows = [[1, 'a'], [2, $long], [3, 'b'], [4, $long . 'c']];
        $this->transport->insert('curl_long_rows', ['id', 'v'], $rows);

        static::assertSame($rows, array_map(
            array_values(...),
            $this->client('curl')->fetchAll('SELECT id, v FROM curl_long_rows ORDER BY id'),
        ));
    }

    #[TestWith(['String', 'a', NAN, 'cannot be written as JSON: Inf and NaN cannot be JSON encoded.'])]
    #[TestWith([
        'String',
        'a',
        new DateTimeImmutable('2026-07-15 UTC'),
        'has a date object in column "v" of type String, at a place where this type takes no date object. Format the date as a text before the insert, or use a date type at that place: Date, Date32, DateTime or DateTime64.',
    ])]
    #[TestWith([
        'Date32',
        '2026-07-15',
        new DateTimeImmutable('9999-12-31 +1 day UTC'),
        'has the date 10000-01-01 in column "v", and ClickHouse reads only the years 1 to 9999.',
    ])]
    #[TestWith([
        'Tuple(a UInt8, b UInt8)',
        [1, 2],
        [1, 2, 3],
        'has a list of 3 values in column "v", and its type Tuple(a UInt8, b UInt8) has 2 elements. Pass one value for each element.',
    ])]
    public function test_a_row_that_insert_refuses_before_and_after_the_request_is_open(
        string $type,
        mixed $value,
        mixed $refused,
        string $reason,
    ): void {
        $this->createTable('curl_refusal', "v {$type}");
        $messages = [];

        foreach ([2, 40_000] as $position) {
            /** @var Closure(): iterable<list<mixed>> $rows */
            $rows = static function () use ($position, $value, $refused): iterable {
                for ($number = 1; $number <= 50_000; $number++) {
                    yield [$number === $position ? $refused : $value];
                }
            };

            try {
                $this->transport->insert('curl_refusal', ['v'], $rows());
            } catch (InvalidArgumentException $exception) {
                $messages[] = $exception->getMessage();
            }
        }

        static::assertSame(
            [
                'Row 2 for ClickHouse table "curl_refusal" ' . $reason,
                'Row 40000 for ClickHouse table "curl_refusal" '
                    . $reason
                    . ' The request was already open, so the server can keep rows before this one.',
            ],
            $messages,
        );
        static::assertSame(1, $this->client('curl')->fetchScalarInt('SELECT 1'));
    }

    public function test_a_late_row_that_the_server_refuses(): void
    {
        $this->createTable('curl_late_server_refusal', 'id UInt8');
        /** @var Closure(): iterable<list<mixed>> $rows */
        $rows = static function (): iterable {
            for ($number = 1; $number <= 200_000; $number++) {
                yield [$number === 40_000 ? 'x' : 1];
            }
        };

        $this->expectException(QueryException::class);
        $this->expectExceptionCode(6);

        $this->transport->insert('curl_late_server_refusal', ['id'], $rows());
    }

    public function test_nan_and_infinite_are_written_as_text(): void
    {
        $this->createTable('curl_not_finite', 'id UInt8, ratio Float64');
        $this->transport->insert('curl_not_finite', ['id', 'ratio'], [[1, 'nan'], [2, 'inf'], [3, '-inf']]);

        static::assertSame(
            [['v' => 'nan'], ['v' => 'inf'], ['v' => '-inf']],
            iterator_to_array(
                $this->transport->stream('SELECT toString(ratio) AS v FROM curl_not_finite ORDER BY id')->rows,
                false,
            ),
        );
    }

    public function test_a_bool_inside_an_array_of_whole_numbers_is_refused(): void
    {
        $this->createTable('curl_bool_in_array', 'ids Array(Int64)');

        try {
            $this->transport->insert('curl_bool_in_array', ['ids'], [[[true]]]);
            static::fail('The bool was accepted.');
        } catch (QueryException $exception) {
            static::assertSame(6, $exception->getCode());
            static::assertStringContainsString("Cannot parse string 'true' as Int64", $exception->getMessage());
        }
    }

    public function test_a_bool_in_a_whole_number_element_of_a_tuple_is_refused(): void
    {
        $this->createTable('curl_bool_in_tuple', 'pair Tuple(a Int64, b String)');
        $this->transport->insert('curl_bool_in_tuple', ['pair'], [[['a' => 1, 'b' => 'x']]]);

        try {
            $this->transport->insert('curl_bool_in_tuple', ['pair'], [[['a' => true, 'b' => 'x']]]);
            static::fail('The bool was accepted.');
        } catch (QueryException $exception) {
            static::assertSame(6, $exception->getCode());
            static::assertStringContainsString("Cannot parse string 'true' as Int64", $exception->getMessage());
        }
    }

    public function test_own_format(): void
    {
        $this->expectException(QueryException::class);
        $this->expectExceptionMessageIsOrContains('The query sets its own output format (Native).');

        $this->transport->stream('SELECT 1 FORMAT Native');
    }

    public function test_the_aliases_of_types_are_those_of_the_server(): void
    {
        static::assertEquals(
            array_column(
                iterator_to_array($this->transport->stream(
                    "SELECT upper(name) AS alias, alias_to FROM system.data_type_families WHERE alias_to != ''",
                )->rows),
                'alias_to',
                'alias',
            ),
            new ReflectionClassConstant(ParameterText::class, 'TYPE_ALIASES')->getValue(),
        );
    }

    public function test_the_largest_parameter_that_needs_encoding(): void
    {
        static::assertSame(
            [['n' => '43690']],
            iterator_to_array($this->transport->stream('SELECT length({v:String}) AS n', ['v' => str_repeat(
                '"',
                43_690,
            )])->rows),
        );
    }

    public function test_timeout(): void
    {
        $this->expectException(QueryException::class);
        $this->expectExceptionMessageIsOrContains('did not finish within 50 ms: curl error 28');

        clickhouse_curl_transport($this->transport->parameters(), clickhouse_curl_options()->withTimeout(50))->stream(
            'SELECT sleep(0.2)',
        );
    }

    public function test_tls_to_a_port_without_tls(): void
    {
        $this->expectException(QueryException::class);
        $this->expectExceptionMessageIsOrContains('Cannot connect to ClickHouse at https://');

        clickhouse_curl_transport($this->transport->parameters()->withSecure())->execute('SELECT 1');
    }

    public function test_wrong_password(): void
    {
        $this->expectException(QueryException::class);
        $this->expectExceptionCode(516);

        clickhouse_curl_transport($this->transport->parameters()->withPassword('secret-password'))->execute('SELECT 1');
    }
}
