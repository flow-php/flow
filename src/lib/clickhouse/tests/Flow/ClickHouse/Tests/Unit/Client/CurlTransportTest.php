<?php

declare(strict_types=1);

namespace Flow\ClickHouse\Tests\Unit\Client;

use ArrayIterator;
use Closure;
use DateTime;
use DateTimeImmutable;
use DateTimeZone;
use Flow\ClickHouse\Client\CurlTransport;
use Flow\ClickHouse\Client\QuerySummary;
use Flow\ClickHouse\Exception\QueryException;
use Flow\ClickHouse\Tests\Context\ScriptedHttpServerContext;
use InvalidArgumentException;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\Attributes\TestWith;
use PHPUnit\Framework\TestCase;
use stdClass;

use function array_fill;
use function array_fill_keys;
use function array_map;
use function explode;
use function Flow\ClickHouse\DSL\clickhouse_connection_dsn;
use function Flow\ClickHouse\DSL\clickhouse_connection_params;
use function Flow\ClickHouse\DSL\clickhouse_curl_options;
use function Flow\ClickHouse\DSL\clickhouse_curl_transport;
use function range;
use function sprintf;
use function str_repeat;
use function strlen;

use const NAN;

final class CurlTransportTest extends TestCase
{
    /**
     * @return iterable<string, array{Closure(CurlTransport): mixed}>
     */
    public static function operations(): iterable
    {
        $parameters = ['note' => 'secret-value'];

        yield 'describe' => [static fn(CurlTransport $t) => $t->describe('SELECT {note:String}', $parameters)];
        yield 'execute' => [static fn(CurlTransport $t) => $t->execute('SELECT {note:String}', $parameters)];
        yield 'stream' => [static fn(CurlTransport $t) => $t->stream('SELECT {note:String}', $parameters)];
    }

    /**
     * @param Closure(CurlTransport): mixed $operation
     */
    #[DataProvider('operations')]
    public function test_a_refused_connection_names_the_query_and_no_secret(Closure $operation): void
    {
        $transport = clickhouse_curl_transport(clickhouse_connection_dsn(
            'http://flow:secret-password@127.0.0.1:1/flow',
        ));

        try {
            $operation($transport);
            static::fail('The connection was not refused.');
        } catch (QueryException $exception) {
            static::assertStringContainsString(
                'Cannot connect to ClickHouse at http://127.0.0.1:1: curl error 7',
                $exception->getMessage(),
            );
            static::assertStringContainsString('SELECT {note:String}', $exception->getMessage());
            static::assertStringNotContainsString('secret', $exception->getMessage());
            static::assertSame(0, $exception->getCode());
            static::assertNull($exception->queryId);
        }
    }

    public function test_a_parameter_above_the_limit_of_the_server(): void
    {
        $this->expectException(QueryException::class);
        $this->expectExceptionMessageIsOrContains(
            'Parameter "note" needs 131073 bytes in the URL, and ClickHouse limits one parameter there to 131072 bytes.',
        );

        clickhouse_curl_transport(clickhouse_connection_dsn('http://127.0.0.1:1'))
            ->execute('SELECT {note:String}', ['note' => str_repeat('a', 131_073)]);
    }

    public function test_the_parameter_limit_counts_the_bytes_of_the_url(): void
    {
        $transport = clickhouse_curl_transport(clickhouse_connection_dsn('http://127.0.0.1:1'));

        $this->expectException(QueryException::class);
        $this->expectExceptionMessageIsOrContains(
            'Parameter "note" needs 131073 bytes in the URL, and ClickHouse limits one parameter there to 131072 bytes.',
        );

        $transport->execute('SELECT {note:String}', ['note' => str_repeat('"', 43_691)]);
    }

    #[TestWith(["<html>\n<h1>Login</h1>\n"])]
    #[TestWith(["[\"id\"]\n<h1>Login</h1>\n"])]
    #[TestWith(["[\"id\"]\n"])]
    #[TestWith(["{\"error\": \"login\"}\n{\"error\": \"login\"}\n"])]
    #[TestWith(["[\"id\"]\n[\"UInt8\", \"UInt8\"]\n"])]
    #[TestWith(["5\n5\n"])]
    #[TestWith(["[\"id\"]\n[\"Enum8('\xFF' = 1)\"]\n"])]
    public function test_a_response_that_does_not_start_with_the_columns(string $body): void
    {
        $server = new ScriptedHttpServerContext();

        try {
            $server
                ->start(
                    "HTTP/1.1 200 OK\r\nX-ClickHouse-Query-Id: id-1\r\nContent-Length: "
                    . strlen($body)
                    . "\r\n\r\n"
                    . $body,
                )
                ->stream('SELECT 1');
            static::fail('The response was accepted.');
        } catch (QueryException $exception) {
            static::assertStringContainsString(
                'does not start with the column names and types.',
                $exception->getMessage(),
            );
            static::assertSame('id-1', $exception->queryId);
        } finally {
            $server->stop();
        }
    }

    #[TestWith(['X-ClickHouse-Summary: {read', [null, null, null, null]])]
    #[TestWith(['X-Other: 1', [null, null, null, null]])]
    #[TestWith(['X-ClickHouse-Summary: {"read_rows":"5","written_bytes":"x"}', [5, null, null, null]])]
    #[TestWith([
        'X-ClickHouse-Summary: {"read_rows":"0","read_bytes":"1","written_rows":"2","written_bytes":"3"}',
        [0, 1, 2, 3],
    ])]
    public function test_a_count_that_the_summary_header_does_not_have_is_null(string $header, array $counts): void
    {
        $server = new ScriptedHttpServerContext();

        try {
            static::assertEquals(
                new QuerySummary('id-1', ...$counts),
                $server
                    ->start("HTTP/1.1 200 OK\r\nContent-Length: 0\r\nX-ClickHouse-Query-Id: id-1\r\n{$header}\r\n\r\n")
                    ->execute('SELECT 1'),
            );
        } finally {
            $server->stop();
        }
    }

    public function test_parameters_above_the_url_limit_of_the_server(): void
    {
        $this->expectException(QueryException::class);
        $this->expectExceptionMessageMatches('/^The 9 parameters of the query need 1179\d{3} bytes, /');

        clickhouse_curl_transport(clickhouse_connection_dsn('http://127.0.0.1:1'))
            ->execute('SELECT 1', array_fill_keys(
                ['a', 'b', 'c', 'd', 'e', 'f', 'g', 'h', 'i'],
                str_repeat('a', 131_072),
            ));
    }

    #[TestWith([false, null, 'http://localhost:8123'])]
    #[TestWith([true, null, 'https://localhost:8443'])]
    #[TestWith([false, 9999, 'http://localhost:9999'])]
    public function test_message_names_the_default_port(bool $secure, ?int $port, string $url): void
    {
        $this->expectException(QueryException::class);
        $this->expectExceptionMessageIsOrContains(sprintf('Cannot connect to ClickHouse at %s: ', $url));

        clickhouse_curl_transport(
            clickhouse_connection_params(port: $port, secure: $secure),
            clickhouse_curl_options()->withProxy('http://127.0.0.1:1'),
        )->execute('SELECT 1');
    }

    #[TestWith(['a.b.c', 'id', '"a.b.c" is not a ClickHouse table name.'])]
    #[TestWith(['events', '', 'Column name "" cannot be written to ClickHouse table "events".'])]
    public function test_insert_refuses_a_name_before_the_connection(
        string $table,
        string $column,
        string $message,
    ): void {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessageIsOrContains($message);

        clickhouse_curl_transport(clickhouse_connection_dsn('http://127.0.0.1:1'))->insert($table, [$column], [[1]]);
    }

    public function test_describe_asks_for_types_on_one_line(): void
    {
        $columns = "[\"name\",\"type\"]\n[\"String\",\"String\"]\n[\"id\",\"UInt8\"]\n";
        $server = new ScriptedHttpServerContext();

        try {
            $server->start(
                "HTTP/1.1 200 OK\r\nContent-Length: " . strlen($columns) . "\r\n\r\n" . $columns,
            )->describe('SELECT {id:UInt8} AS id', ['id' => 1]);

            static::assertSame(
                "DESCRIBE (SELECT {id:UInt8} AS id\n) SETTINGS print_pretty_type_names = 0",
                explode("\r\n\r\n", $server->requests()[0], 2)[1],
            );
        } finally {
            $server->stop();
        }
    }

    public function test_insert_of_no_row_sends_no_insert(): void
    {
        $columns = "[\"name\",\"type\"]\n[\"String\",\"String\"]\n[\"id\",\"String\"]\n";
        $server = new ScriptedHttpServerContext();

        try {
            static::assertEquals(
                new QuerySummary(null, 0, 0, 0, 0),
                $server->start(
                    "HTTP/1.1 200 OK\r\nContent-Length: " . strlen($columns) . "\r\n\r\n" . $columns,
                )->insert('events', ['id'], new ArrayIterator([])),
            );
            static::assertCount(1, $server->requests());
        } finally {
            $server->stop();
        }
    }

    #[TestWith([NAN, 'Inf and NaN cannot be JSON encoded'])]
    #[TestWith(["\xFF", 'Malformed UTF-8 characters, possibly incorrectly encoded'])]
    public function test_insert_refuses_a_row_that_is_not_json_before_the_insert(
        float|string $value,
        string $reason,
    ): void {
        $columns = "[\"name\",\"type\"]\n[\"String\",\"String\"]\n[\"id\",\"String\"]\n";
        $server = new ScriptedHttpServerContext();

        try {
            $server->start("HTTP/1.1 200 OK\r\nContent-Length: " . strlen($columns) . "\r\n\r\n" . $columns)->insert(
                'events',
                ['id'],
                [["a\nb"], [$value]],
            );
            static::fail('The row was accepted.');
        } catch (InvalidArgumentException $exception) {
            static::assertSame(
                'Row 2 for ClickHouse table "events" cannot be written as JSON: ' . $reason . '.',
                $exception->getMessage(),
            );
            static::assertCount(1, $server->requests());
        } finally {
            $server->stop();
        }
    }

    #[TestWith(['Date', '"2026-07-15"'])]
    #[TestWith(['Date32', '"2026-07-15"'])]
    #[TestWith(['DateTime', '"2026-07-14T22:30:00.123456+00:00"'])]
    #[TestWith(["DateTime('Asia/Tokyo')", '"2026-07-14T22:30:00.123456+00:00"'])]
    #[TestWith(['DateTime64(6)', '"2026-07-14T22:30:00.123456+00:00"'])]
    #[TestWith(['Nullable(Date)', '"2026-07-15"'])]
    #[TestWith(['Nullable(Date32)', '"2026-07-15"'])]
    #[TestWith(['Nullable(DateTime)', '"2026-07-14T22:30:00.123456+00:00"'])]
    #[TestWith(["Nullable(DateTime64(6, 'Europe/Warsaw'))", '"2026-07-14T22:30:00.123456+00:00"'])]
    #[TestWith(['LowCardinality(Date)', '"2026-07-15"'])]
    #[TestWith(['LowCardinality(Nullable(DateTime))', '"2026-07-14T22:30:00.123456+00:00"'])]
    public function test_insert_writes_a_date_as_the_column_type_needs_it(string $type, string $text): void
    {
        $columns = "[\"name\",\"type\"]\n[\"String\",\"String\"]\n[\"id\",\"UInt8\"]\n[\"at\",\"{$type}\"]\n";
        $server = new ScriptedHttpServerContext();

        try {
            $server->start(
                "HTTP/1.1 200 OK\r\nContent-Length: " . strlen($columns) . "\r\n\r\n" . $columns,
                "HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n",
            )->insert(
                'events',
                ['id', 'at'],
                [
                    [1, new DateTimeImmutable('2026-07-15 00:30:00.123456 Europe/Warsaw')],
                    [2, new DateTime('2026-07-15 00:30:00.123456 Europe/Warsaw')],
                    [3, null],
                    [4, '2026-07-15'],
                ],
            );

            static::assertSame(
                "[1,{$text}]\n[2,{$text}]\n[3,null]\n[4,\"2026-07-15\"]\n",
                explode("\r\n\r\n", $server->requests()[1], 2)[1],
            );
        } finally {
            $server->stop();
        }
    }

    #[TestWith(['Date32', '0000-06-01', '0000-06-01'])]
    #[TestWith(['Date32', '-0044-03-15', '-0044-03-15'])]
    #[TestWith(['DateTime64(6)', '0001-01-01 00:30:00 +02:00', '0000-12-31'])]
    #[TestWith(['Date32', '9999-12-31 +1 day', '10000-01-01'])]
    #[TestWith(['DateTime64(6)', '9999-12-31 23:30:00 -02:00', '10000-01-01'])]
    public function test_insert_refuses_a_year_outside_1_to_9999_before_the_insert(
        string $type,
        string $date,
        string $refused,
    ): void {
        $columns = "[\"name\",\"type\"]\n[\"String\",\"String\"]\n[\"at\",\"{$type}\"]\n";
        $server = new ScriptedHttpServerContext();

        try {
            $server->start("HTTP/1.1 200 OK\r\nContent-Length: " . strlen($columns) . "\r\n\r\n" . $columns)->insert(
                'events',
                ['at'],
                [[null], [new DateTimeImmutable($date)]],
            );
            static::fail('The date was accepted.');
        } catch (InvalidArgumentException $exception) {
            static::assertSame(
                "Row 2 for ClickHouse table \"events\" has the date {$refused} in column \"at\", and ClickHouse reads only the years 1 to 9999.",
                $exception->getMessage(),
            );
            static::assertCount(1, $server->requests());
        } finally {
            $server->stop();
        }
    }

    /**
     * @param array<array-key, mixed>|stdClass $value
     */
    #[DataProvider('nested_dates')]
    public function test_insert_writes_a_date_object_inside_another_value_as_its_text(
        string $type,
        array|stdClass $value,
        string $body,
    ): void {
        $columns = "[\"name\",\"type\"]\n[\"String\",\"String\"]\n[\"at\",\"{$type}\"]\n";
        $server = new ScriptedHttpServerContext();

        try {
            $server->start(
                "HTTP/1.1 200 OK\r\nContent-Length: " . strlen($columns) . "\r\n\r\n" . $columns,
                "HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n",
            )->insert('events', ['at'], [[null], [$value]]);

            static::assertSame("[null]\n[{$body}]\n", explode("\r\n\r\n", $server->requests()[1], 2)[1]);
        } finally {
            $server->stop();
        }
    }

    /**
     * @return iterable<string, array{string, array<array-key, mixed>|stdClass, string}>
     */
    public static function nested_dates(): iterable
    {
        $date = new DateTimeImmutable('2026-07-15 01:02:03.5', new DateTimeZone('Europe/Warsaw'));
        $instant = '"2026-07-14T23:02:03.500000+00:00"';

        yield 'array' => ['Array(DateTime)', ['2026-07-15', $date, null], "[\"2026-07-15\",{$instant},null]"];
        yield 'nullable in an array' => ['Array(Nullable(Date32))', [null, $date], '[null,"2026-07-15"]'];
        yield 'map' => ['Map(String, Date)', ['a' => $date], '{"a":"2026-07-15"}'];
        yield 'map as an object' => ['Map(String, Date)', (object) ['a' => $date], '{"a":"2026-07-15"}'];
        yield 'map as an object with number keys' => ['Map(UInt8, Date)', (object) [$date], '{"0":"2026-07-15"}'];
        yield 'empty map as an object in an array' => ['Array(Map(String, Date))', [new stdClass()], '[{}]'];
        yield 'tuple as an object' => [
            'Tuple(id UInt8, at DateTime)',
            (object) ['id' => 1, 'at' => $date],
            "{\"id\":1,\"at\":{$instant}}",
        ];
        yield 'tuple by name in an array' => [
            'Array(Tuple(id UInt8, at DateTime64(3)))',
            [['id' => 1, 'at' => $date]],
            "[{\"id\":1,\"at\":{$instant}}]",
        ];
        yield 'tuple by position' => [
            'Tuple(Date, LowCardinality(String), DateTime)',
            [$date, 'a', $date],
            "[\"2026-07-15\",\"a\",{$instant}]",
        ];
        yield 'text in a tuple' => ['Tuple(a Date, b String)', ['b' => 'x', 'a' => 'raw'], '{"b":"x","a":"raw"}'];
        yield 'no date type' => ['Array(Tuple(String, UInt8))', [['a', 1]], '[["a",1]]'];
    }

    #[DataProvider('lists')]
    public function test_insert_writes_a_value_in_the_form_that_the_server_reads(
        string $type,
        mixed $value,
        string $body,
    ): void {
        $columns = "[\"name\",\"type\"]\n[\"String\",\"String\"]\n[\"at\",\"{$type}\"]\n";
        $server = new ScriptedHttpServerContext();

        try {
            $server->start(
                "HTTP/1.1 200 OK\r\nContent-Length: " . strlen($columns) . "\r\n\r\n" . $columns,
                "HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n",
            )->insert('events', ['at'], [[$value]]);

            static::assertSame("[{$body}]\n", explode("\r\n\r\n", $server->requests()[1], 2)[1]);
        } finally {
            $server->stop();
        }
    }

    /**
     * @return iterable<string, array{string, mixed, string}>
     */
    public static function lists(): iterable
    {
        $date = new DateTimeImmutable('2026-07-15 01:02:03.5', new DateTimeZone('Europe/Warsaw'));

        yield 'list for a named tuple' => ['Tuple(a UInt8, b UInt8)', [1, 2], '{"a":1,"b":2}'];
        yield 'names for a named tuple' => ['Tuple(a UInt8, b UInt8)', ['b' => 2, 'a' => 1], '{"b":2,"a":1}'];
        yield 'list for a tuple without names' => ['Tuple(UInt8, UInt8)', [1, 2], '[1,2]'];
        yield 'list for a map' => ['Map(UInt8, UInt8)', [7], '{"0":7}'];
        yield 'number keys for a map' => ['Map(UInt8, UInt8)', [3 => 7], '{"3":7}'];
        yield 'text keys for a map' => ['Map(String, String)', ['a' => 'x'], '{"a":"x"}'];
        yield 'maps in an array' => ['Array(Map(UInt8, UInt8))', [[7], []], '[{"0":7},{}]'];
        yield 'named tuple in a map' => [
            'Map(String, Tuple(a UInt8, b UInt8))',
            ['k' => [1, 2]],
            '{"k":{"a":1,"b":2}}',
        ];
        yield 'named tuples in an array' => [
            'Array(Tuple(a UInt8, b Date))',
            [[1, $date]],
            '[{"a":1,"b":"2026-07-15"}]',
        ];
        yield 'date in an aggregate' => [
            'SimpleAggregateFunction(max, DateTime)',
            $date,
            '"2026-07-14T23:02:03.500000+00:00"',
        ];
        yield 'day in an aggregate' => ['SimpleAggregateFunction(max, Date)', $date, '"2026-07-15"'];
    }

    public function test_insert_refuses_a_list_with_another_count_than_the_named_tuple(): void
    {
        $columns = "[\"name\",\"type\"]\n[\"String\",\"String\"]\n[\"pairs\",\"Array(Tuple(a UInt8, b UInt8))\"]\n";
        $server = new ScriptedHttpServerContext();

        try {
            $server->start("HTTP/1.1 200 OK\r\nContent-Length: " . strlen($columns) . "\r\n\r\n" . $columns)->insert(
                'events',
                ['pairs'],
                [[[[1, 2]]], [[[1, 2, 3]]]],
            );
            static::fail('The list was accepted.');
        } catch (InvalidArgumentException $exception) {
            static::assertSame(
                'Row 2 for ClickHouse table "events" has a list of 3 values in column "pairs", and its type Tuple(a UInt8, b UInt8) has 2 elements. Pass one value for each element.',
                $exception->getMessage(),
            );
        } finally {
            $server->stop();
        }
    }

    public function test_insert_refuses_a_year_that_clickhouse_does_not_read_inside_another_value(): void
    {
        $columns = "[\"name\",\"type\"]\n[\"String\",\"String\"]\n[\"at\",\"Array(DateTime)\"]\n";
        $server = new ScriptedHttpServerContext();

        try {
            $server->start("HTTP/1.1 200 OK\r\nContent-Length: " . strlen($columns) . "\r\n\r\n" . $columns)->insert(
                'events',
                ['at'],
                [[[]], [[new DateTimeImmutable('9999-12-31 23:30:00 -02:00')]]],
            );
            static::fail('The date was accepted.');
        } catch (InvalidArgumentException $exception) {
            static::assertSame(
                'Row 2 for ClickHouse table "events" has the date 10000-01-01 in column "at", and ClickHouse reads only the years 1 to 9999.',
                $exception->getMessage(),
            );
        } finally {
            $server->stop();
        }
    }

    public function test_insert_writes_dates_and_empty_maps_in_one_row(): void
    {
        $columns = "[\"name\",\"type\"]\n[\"String\",\"String\"]\n[\"tags\",\"Map(String, UInt8)\"]\n[\"on\",\"Date\"]\n[\"days\",\"Array(Date)\"]\n";
        $server = new ScriptedHttpServerContext();
        $date = new DateTimeImmutable('2026-07-15 UTC');

        try {
            $server->start(
                "HTTP/1.1 200 OK\r\nContent-Length: " . strlen($columns) . "\r\n\r\n" . $columns,
                "HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n",
            )->insert('events', ['days', 'on', 'tags'], [[['2026-07-15'], $date, []]]);

            static::assertSame(
                "[[\"2026-07-15\"],\"2026-07-15\",{}]\n",
                explode("\r\n\r\n", $server->requests()[1], 2)[1],
            );
        } finally {
            $server->stop();
        }
    }

    /**
     * @param list<list<mixed>> $rows
     */
    #[TestWith([
        'Map(String, UInt8)',
        [[[], []], [[], ['a' => 1]], [[1], []]],
        "[[],{}]\n[[],{\"a\":1}]\n[[1],{}]\n",
    ])]
    #[TestWith(['SimpleAggregateFunction(sumMap, Map(String, Int64))', [[[], []]], "[[],{}]\n"])]
    #[TestWith(['Array(UInt8)', [[[], []]], "[[],[]]\n"])]
    #[TestWith(['Array(Map(String, UInt8))', [[[], []], [[], [[]]]], "[[],[]]\n[[],[{}]]\n"])]
    public function test_insert_writes_an_empty_array_for_a_map_as_an_object(
        string $type,
        array $rows,
        string $body,
    ): void {
        $columns = "[\"name\",\"type\"]\n[\"String\",\"String\"]\n[\"v\",\"{$type}\"]\n[\"list\",\"Array(UInt8)\"]\n";
        $server = new ScriptedHttpServerContext();

        try {
            $server->start(
                "HTTP/1.1 200 OK\r\nContent-Length: " . strlen($columns) . "\r\n\r\n" . $columns,
                "HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n",
            )->insert('events', ['list', 'v'], $rows);

            static::assertSame($body, explode("\r\n\r\n", $server->requests()[1], 2)[1]);
        } finally {
            $server->stop();
        }
    }

    public function test_insert_statement_above_the_url_limit_of_the_server(): void
    {
        $columns = array_map(static fn(int $number): string => 'column_' . $number, range(1, 4_000));
        $body = '["name","type"]' . "\n" . '["String","String"]' . "\n";

        foreach ($columns as $column) {
            $body .= '["' . $column . '","Decimal(18, 2)"]' . "\n";
        }

        $server = new ScriptedHttpServerContext();

        try {
            $this->expectException(QueryException::class);
            $this->expectExceptionMessageMatches(
                '/^The INSERT into "events" with 4000 columns needs \d{7} bytes, and ClickHouse limits one statement to about 1048576 bytes\. Insert fewer columns in one call\.$/',
            );

            $server->start("HTTP/1.1 200 OK\r\nContent-Length: " . strlen($body) . "\r\n\r\n" . $body)->insert(
                'events',
                $columns,
                [array_fill(0, 4_000, 1)],
            );
        } finally {
            $server->stop();
        }
    }

    public function test_insert_without_rows_sends_no_request(): void
    {
        static::assertEquals(
            new QuerySummary(null, 0, 0, 0, 0),
            clickhouse_curl_transport(clickhouse_connection_dsn('http://127.0.0.1:1'))->insert('events', ['id'], []),
        );
    }

    public function test_a_row_arrives_before_the_server_sends_the_next_one(): void
    {
        $server = new ScriptedHttpServerContext();

        try {
            $rows = $server
                ->startWithoutTheRest("HTTP/1.1 200 OK\r\nContent-Length: 25\r\n\r\n[\"id\"]\n[\"UInt8\"]\n[1]\n")
                ->stream('SELECT id FROM t')->rows;

            static::assertSame(['id' => 1], $rows->current());

            $server->sendRest("[2]\n");
            $rows->next();

            static::assertSame(['id' => 2], $rows->current());

            $rows->next();

            static::assertFalse($rows->valid());
        } finally {
            $server->stop();
        }
    }

    #[TestWith(["X-ClickHouse-Query-Id: id-1\r\n", "[\"id\"]\n[\"UInt8\"]\n[1]\n", 'id-1'])]
    #[TestWith(["X-ClickHouse-Query-Id: id-1\r\n", '', 'id-1'])]
    #[TestWith(['', "[\"id\"]\n[\"UInt8\"]\n[1]\n", null])]
    #[TestWith(['', '', null])]
    public function test_a_stream_has_the_query_id_of_the_response(string $header, string $body, ?string $queryId): void
    {
        $server = new ScriptedHttpServerContext();

        try {
            static::assertSame(
                $queryId,
                $server
                    ->start("HTTP/1.1 200 OK\r\n{$header}Content-Length: " . strlen($body) . "\r\n\r\n" . $body)
                    ->stream('SELECT id FROM t')->queryId,
            );
        } finally {
            $server->stop();
        }
    }

    public function test_the_credentials_are_only_in_the_headers(): void
    {
        $server = new ScriptedHttpServerContext();
        $columns = "[\"name\",\"type\"]\n[\"String\",\"String\"]\n[\"id\",\"UInt8\"]\n";
        $described = "HTTP/1.1 200 OK\r\nContent-Length: " . strlen($columns) . "\r\n\r\n" . $columns;
        $empty = "HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n";

        try {
            $transport = $server->start($described, $empty, $empty, $described, $empty);
            $transport->describe('SELECT 1');
            $transport->execute('SELECT 1');
            $transport->stream('SELECT 1');
            $transport->insert('events', ['id'], [[1]]);
            $requests = $server->requests();

            static::assertCount(5, $requests);

            foreach ($requests as $request) {
                [$requestLine, $headers] = explode("\r\n", $request, 2);

                static::assertStringStartsWith('POST /?', $requestLine);
                static::assertStringNotContainsString('secret', $requestLine);
                static::assertStringContainsString('X-ClickHouse-User: secret-user', $headers);
                static::assertStringContainsString('X-ClickHouse-Key: secret-password', $headers);
            }
        } finally {
            $server->stop();
        }
    }

    public function test_parameters(): void
    {
        $parameters = clickhouse_connection_params();

        static::assertSame($parameters, clickhouse_curl_transport($parameters)->parameters());
    }

    public function test_clickhouse_curl_transport(): void
    {
        $parameters = clickhouse_connection_params(database: 'flow');
        $options = clickhouse_curl_options()->withTimeout(60_000);

        static::assertEquals(
            new CurlTransport($parameters, clickhouse_curl_options()),
            clickhouse_curl_transport($parameters),
        );
        static::assertEquals(
            new CurlTransport($parameters, $options),
            clickhouse_curl_transport($parameters, $options),
        );
    }

    #[TestWith(['clickhouse://localhost:9000/flow', 'clickhouse'])]
    #[TestWith(['clickhouses://localhost/flow', 'clickhouses'])]
    public function test_native_parameters_are_refused_before_any_connection(string $dsn, string $scheme): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessageIs(
            "The connection has the scheme {$scheme}://, which is the native protocol. The curl transport speaks HTTP. Use clickhouse_extension_transport() for it, or write the DSN with http:// or https:// and the HTTP port.",
        );

        clickhouse_curl_transport(clickhouse_connection_dsn($dsn));
    }
}
