<?php

declare(strict_types=1);

namespace Flow\ClickHouse\Tests\Integration\Client;

use DateTimeImmutable;
use DateTimeZone;
use Flow\ClickHouse\Exception\QueryException;
use Flow\ClickHouse\Tests\Context\TransportsContext;
use Flow\ClickHouse\Tests\Integration\ClickHouseTestCase;
use Generator;
use InvalidArgumentException;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\Attributes\DataProviderExternal;

use function bin2hex;
use function explode;
use function Flow\ClickHouse\DSL\clickhouse_curl_transport;
use function Flow\ClickHouse\DSL\clickhouse_extension_transport;
use function iterator_to_array;
use function microtime;
use function random_bytes;
use function str_repeat;
use function usleep;

use const INF;
use const PHP_INT_MIN;

final class TransportContractTest extends ClickHouseTestCase
{
    /**
     * @return Generator<string, list<mixed>>
     */
    public static function changes(): Generator
    {
        yield from TransportsContext::withCases([
            ['ALTER TABLE transport_read_only DELETE WHERE id = 1'],
            ['DROP TABLE transport_read_only'],
            ['INSERT INTO transport_read_only VALUES (2)'],
        ]);
    }

    /**
     * @return Generator<string, list<mixed>>
     */
    public static function date_text_parameters(): Generator
    {
        yield from TransportsContext::withCases([
            ['Date', '2149-06-06', '2149-06-06'],
            ['DateTime', '2106-02-07 06:28:15', '2106-02-07T06:28:15Z'],
            ['DateTime64(6)', '1969-12-31 23:59:59.5', '1969-12-31T23:59:59.500000Z'],
            ['Array(Date)', ['1970-01-01'], ['1970-01-01']],
            ['Nullable(Date)', null, null],
        ]);
    }

    /**
     * @return Generator<string, list<mixed>>
     */
    public static function date_time_parameters(): Generator
    {
        yield from TransportsContext::withCases([
            ['DateTime',               '2026-07-15T10:34:56Z'],
            ['DateTime64(6)',          '2026-07-15T10:34:56.123456Z'],
            ["DateTime('Asia/Tokyo')", '2026-07-15T10:34:56Z'],
        ]);
    }

    /**
     * @return Generator<string, list<mixed>>
     */
    public static function described_queries(): Generator
    {
        yield from TransportsContext::withCases([
            ['SELECT {id:UInt64} AS id, 1.5 AS price'],
            ['SELECT {id:UInt64} AS id, 1.5 AS price -- the last comment'],
            ['SELECT {id:UInt64} AS id, 1.5 AS price;'],
            ["SELECT {id:UInt64} AS id, 1.5 AS price ;\n"],
            ['SELECT {id:UInt64} AS id, 1.5 AS price -- note;'],
            ['SELECT {id:UInt64} AS id, 1.5 AS price; -- end'],
        ]);
    }

    /**
     * @return Generator<string, list<mixed>>
     */
    public static function parameters(): Generator
    {
        yield from TransportsContext::withCases([
            ['Nullable(String)', null, null],
            ['Bool', true, true],
            ['UInt8', false, 0],
            ['Int64', -5, -5],
            ['Float64', 0.30000000000000004, 0.30000000000000004],
            ['String', "a\tb\nc\\d'e", "a\tb\nc\\d'e"],
            ['String', '', ''],
            ['Array(String)', ["a\tb'", 'c'], ["a\tb'", 'c']],
            ['Array(Nullable(UInt8))', [1, null], [1, null]],
            ['Array(Array(Int64))', [[1], [2, 3]], [[1], [2, 3]]],
        ]);
    }

    /**
     * @return Generator<string, list<mixed>>
     */
    public static function queries_with_two_columns_of_one_name(): Generator
    {
        yield from TransportsContext::withCases([
            ['SELECT 1 AS id, 1 AS id', 'id'],
            ['SELECT 1, 1',             '1'],
        ]);
    }

    /**
     * @return Generator<string, list<mixed>>
     */
    public static function refused_values(): Generator
    {
        yield from TransportsContext::withCases([
            ['UInt8', 256],
            ['UInt8', null],
            ['Nullable(UInt8)', 256],
            ['Array(UInt8)', [256]],
            ['Array(UInt8)', [null]],
            ['Array(UInt8)', null],
            ['Map(String, UInt8)', ['k' => null]],
            ['Tuple(a UInt8)', ['a' => null]],
            ['Tuple(a UInt8, b String)', ['a' => 1]],
            ['Tuple(a UInt8)', ['a' => 1, 'b' => 2]],
            ['Date', null],
            ['Date', '2300-01-01'],
            ['Date', new DateTimeImmutable('2300-01-01 UTC')],
            ['Date', new DateTimeImmutable('1960-01-01 UTC')],
            ['DateTime', new DateTimeImmutable('2300-01-01 UTC')],
            ['DateTime', new DateTimeImmutable('1960-01-01 UTC')],
            ['Array(Date)', [null]],
            ['String', null],
            ['UInt16', true],
            ['Decimal(18, 2)', true],
            ['Float32', true],
            ['UInt64', '18446744073709551616'],
            ['Decimal(18, 2)', '1.239'],
            ['Decimal(18, 2)', 0.0000001],
            ['Decimal(18, 2)', 1.0e+25],
            ['Nullable(Decimal(18, 2))', '1.239'],
            ['Array(Decimal(18, 2))', ['1.239']],
            ['Float32', 1.0e+39],
            ['Nullable(Float32)', 1.0e+39],
            ['Array(Float32)', [1.0e+39]],
            ['SimpleAggregateFunction(max, UInt8)', 256],
            ['SimpleAggregateFunction(max, UInt8)', null],
            ['Map(UInt8, String)', ['256' => 'a']],
            ['Map(UInt8, String)', ['5' => null]],
        ], [
            ['UInt256', '115792089237316195423570985008687907853269984665640564039457584007913129639936'],
            ['LowCardinality(UInt8)', 256],
            ['LowCardinality(UInt8)', null],
            ['LowCardinality(Nullable(UInt8))', 256],
            ['Nested(a UInt8, b String)', [['a' => 256, 'b' => 'x']]],
            ['Nested(a UInt8, b String)', [['a' => 1, 'b' => null]]],
            ['Polygon', [[[1.5, null]]]],
        ]);
    }

    /**
     * @return Generator<string, list<mixed>>
     */
    public static function stored_values(): Generator
    {
        $instant = new DateTimeImmutable('2026-07-15 00:30:00.123456 Europe/Warsaw');
        $smallest = '-57896044618658097711785492504343953926634992332820282019728792003956564819968';

        yield from TransportsContext::withCases([
            ['String', '5', '5'],
            ['String', 5, '5'],
            ['Nullable(UInt8)', 7, 7],
            ['Nullable(UInt8)', null, null],
            ['UInt8', 255, 255],
            ['UInt8', true, 1],
            ['UInt8', false, 0],
            ['Bool', true, true],
            ['Int64', PHP_INT_MIN, PHP_INT_MIN],
            ['Decimal(18, 2)', 1234.56, '1234.56'],
            ['Decimal(18, 8)', 0.0000001, '0.0000001'],
            ['Decimal(18, 8)', '100e-2', '1'],
            ['Decimal(38, 2)', 1.0e+25, '10000000000000000000000000'],
            ['Float32', 1.5, 1.5],
            ['Float64', 0.30000000000000004, 0.30000000000000004],
            ['LowCardinality(String)', 'x', 'x'],
            ['LowCardinality(Nullable(String))', null, null],
            ['Array(UInt8)', [1, 2], [1, 2]],
            ['Array(Nullable(UInt8))', [1, null], [1, null]],
            ['Map(String, UInt64)', ['k' => 1], ['k' => '1']],
            ['Tuple(a UInt8, b String)', ['b' => 'x', 'a' => 1], ['a' => 1, 'b' => 'x']],
            ['Tuple(UInt8, String)', [1, 'x'], [1, 'x']],
            [
                'Array(Tuple(a UInt64, b Nullable(Float32)))',
                [['a' => 1, 'b' => null]],
                [['a' => '1', 'b' => null]],
            ],
            ["Enum8('a' = 1, 'b, c)' = 2)", 'b, c)', 'b, c)'],
            ['FixedString(3)', 'abc', 'abc'],
            ["DateTime64(6, 'Europe/Warsaw')", '2026-10-25T01:30:00.5Z', '2026-10-25T01:30:00.500000Z'],
            ['UUID', '61f0c404-5cb3-11e7-907b-a6006ad3dba0', '61f0c404-5cb3-11e7-907b-a6006ad3dba0'],
            ['IPv4', '1.2.3.4', '1.2.3.4'],
            ['Date32', '1900-01-02', '1900-01-02'],
            ['Date', $instant, '2026-07-15'],
            ['Nullable(Date32)', $instant, '2026-07-15'],
            ['DateTime', $instant, '2026-07-14T22:30:00Z'],
            ["DateTime('Asia/Tokyo')", $instant, '2026-07-14T22:30:00Z'],
            ["DateTime64(6, 'Europe/Warsaw')", $instant, '2026-07-14T22:30:00.123456Z'],
            [
                'DateTime64(6)',
                new DateTimeImmutable('1850-06-01 21:18:59 Asia/Tokyo'),
                '1850-06-01T12:00:00.000000Z',
            ],
            ['DateTime64(6)', new DateTimeImmutable('1969-12-31 23:59:59.5 UTC'), '1969-12-31T23:59:59.500000Z'],
            ['Time64(6)', '12:34:56.123456', '12:34:56.123456'],
            ['Point', [1.5, 2.5], [1.5, 2.5]],
            ['Ring', [[1.5, 2.5]], [[1.5, 2.5]]],
            ['Decimal(18, 2)', '0e-9', '0'],
            ['Decimal(18, 2)', '-0.0E+99', '0'],
            ['Decimal(2, 2)', '0e99999999999', '0'],
            ['SimpleAggregateFunction(max, UInt8)', 5, 5],
            ['SimpleAggregateFunction(anyLast, String)', 'x', 'x'],
            ['Map(UInt8, String)', ['5' => 'a'], [5 => 'a']],
            ['Map(String, UInt64)', [], []],
            ['Array(UInt8)', [], []],
        ], [
            ['BFloat16', 1.5, 1.5],
            ['Variant(String, UInt64)', 'x', 'x'],
            ['Dynamic', 'x', 'x'],
            ['JSON', ['a' => 'x'], ['a' => 'x']],
            ['LineString', [[1.5, 2.5]], [[1.5, 2.5]]],
            ['Int256', $smallest, $smallest],
            ['Float32', 'inf', INF],
            ['Array(Array(UInt8))', [[], [1, 2]], [[], [1, 2]]],
            ['Map(LowCardinality(String), Array(UInt64))', ['k' => [1, 2]], ['k' => ['1', '2']]],
            ['LowCardinality(Nullable(DateTime))', $instant, '2026-07-14T22:30:00Z'],
            ['LowCardinality(UInt8)', 5, 5],
            ['LowCardinality(Nullable(UInt8))', null, null],
            ['Map(LowCardinality(UInt8), UInt8)', ['5' => 6], [5 => 6]],
            ['Nested(a UInt8, b String)', [['a' => 1, 'b' => 'x']], [['a' => 1, 'b' => 'x']]],
            ['Polygon', [[[1.5, 2.5]]], [[[1.5, 2.5]]]],
            ['MultiLineString', [[[1.5, 2.5]]], [[[1.5, 2.5]]]],
            ['MultiPolygon', [[[[1.5, 2.5]]]], [[[[1.5, 2.5]]]]],
        ]);
    }

    #[DataProviderExternal(TransportsContext::class, 'transports')]
    public function test_a_loop_left_after_one_row_leaves_the_transport_usable(string $transport): void
    {
        $this->transport = $this->transport($transport);

        foreach ($this->transport->stream('SELECT number FROM numbers(1000000)')->rows as $row) {
            static::assertSame(['number' => '0'], $row);

            break;
        }

        static::assertSame([['1' => 1]], iterator_to_array($this->transport->stream('SELECT 1')->rows));
    }

    #[DataProviderExternal(TransportsContext::class, 'transports')]
    public function test_a_result_that_is_never_read_closes_the_connection(string $transport): void
    {
        $this->transport = $this->transport($transport);
        $result = $this->transport->stream("SELECT 'never-read' AS marker, number FROM system.numbers");
        $running = "SELECT count() AS n FROM system.processes WHERE query LIKE concat('SELECT ''never', '-read''%')";

        static::assertSame([['n' => '1']], iterator_to_array($this->transport->stream($running)->rows));

        unset($result);
        $until = microtime(true) + 2;

        while (
            ($left = iterator_to_array($this->transport->stream($running)->rows)) !== [['n' => '0']]
            && microtime(true) < $until
        ) {
            usleep(5_000);
        }

        static::assertSame([['n' => '0']], $left);
    }

    #[DataProviderExternal(TransportsContext::class, 'transports')]
    public function test_a_setting_of_the_connection_reaches_the_server(string $transport): void
    {
        static::assertSame(
            [['threads' => 1]],
            iterator_to_array($this->transport($transport, ['max_threads' => '1'])->stream(
                "SELECT getSetting('max_threads') AS threads",
            )->rows),
        );
    }

    #[DataProvider('changes')]
    public function test_a_change_is_refused_by_stream(string $transport, string $sql): void
    {
        $this->transport = $this->transport($transport);
        $this->createTable('transport_read_only', 'id UInt8');
        $this->transport->execute('INSERT INTO transport_read_only VALUES (1)');

        try {
            $this->transport->stream($sql);
            static::fail('The change was accepted.');
        } catch (QueryException $exception) {
            static::assertSame(164, $exception->getCode());
        }

        static::assertSame(
            [['id' => 1]],
            iterator_to_array($this->transport->stream('SELECT id FROM transport_read_only')->rows),
        );
    }

    #[DataProviderExternal(TransportsContext::class, 'transports')]
    public function test_a_syntax_error_has_the_code_and_the_query_id(string $transport): void
    {
        try {
            $this->transport($transport)->stream('SELEC 1');
            static::fail('The query was accepted.');
        } catch (QueryException $exception) {
            static::assertSame(62, $exception->getCode());
            static::assertNotNull($exception->queryId);
            static::assertStringContainsString('ClickHouse refused the query (code 62)', $exception->getMessage());
        }
    }

    #[DataProvider('described_queries')]
    public function test_describe(string $transport, string $sql): void
    {
        static::assertSame(
            [['name' => 'id', 'type' => 'UInt64'], ['name' => 'price', 'type' => 'Float64']],
            $this->transport($transport)->describe($sql, ['id' => 1]),
        );
    }

    #[DataProviderExternal(TransportsContext::class, 'transports')]
    public function test_execute_returns_the_summary(string $transport): void
    {
        $this->transport = $this->transport($transport);
        $this->createTable('transport_execute', 'id UInt8');
        $summary = $this->transport->execute('INSERT INTO transport_execute VALUES (1), (2)');

        static::assertSame(2, $summary->writtenRows);
        static::assertGreaterThan(0, $summary->writtenBytes);
        static::assertNotNull($summary->queryId);
    }

    #[DataProviderExternal(TransportsContext::class, 'transports')]
    public function test_failure_after_the_first_rows(string $transport): void
    {
        $delivered = 0;

        try {
            foreach ($this->transport($transport)->stream(
                'SELECT throwIf(number = 500000) AS v FROM numbers(1000000) SETTINGS max_block_size = 1000',
            )->rows as $_row) {
                $delivered++;
            }

            static::fail('The query did not fail.');
        } catch (QueryException $exception) {
            static::assertGreaterThan(0, $delivered);
            static::assertSame(395, $exception->getCode());
            static::assertNotNull($exception->queryId);
            static::assertStringContainsString(
                "ClickHouse stopped the query after {$delivered} rows (code 395)",
                $exception->getMessage(),
            );
        }
    }

    #[DataProviderExternal(TransportsContext::class, 'transports')]
    public function test_insert_then_stream(string $transport): void
    {
        $this->transport = $this->transport($transport);
        $this->createTable('transport_insert', "id UInt64, price Decimal(18, 2), name String DEFAULT 'none'");

        $summary = $this->transport->insert(
            'transport_insert',
            ['price', 'id'],
            [
                ['1234567890123456.78', '18446744073709551615'],
                [2.5,                   1],
            ],
        );

        static::assertSame(2, $summary->writtenRows);
        static::assertNotNull($summary->queryId);
        static::assertSame(
            [
                ['id' => '1', 'price' => '2.5', 'name' => 'none'],
                ['id' => '18446744073709551615', 'price' => '1234567890123456.78', 'name' => 'none'],
            ],
            iterator_to_array($this->transport->stream('SELECT * FROM transport_insert ORDER BY id')->rows),
        );
    }

    #[DataProviderExternal(TransportsContext::class, 'transports')]
    public function test_insert_with_names_that_need_quotes(string $transport): void
    {
        $this->transport = $this->transport($transport);
        $this->createTable('transport_insert_names', "`it's a \\`b\\\\` UInt8, `c.d` String");
        $this->transport->insert('flow.transport_insert_names', ["it's a `b\\", 'c.d'], [[1, "a'\\\n"]]);

        static::assertSame(
            [["it's a `b\\" => 1, 'c.d' => "a'\\\n"]],
            iterator_to_array($this->transport->stream('SELECT * FROM transport_insert_names')->rows),
        );
    }

    #[DataProvider('stored_values')]
    public function test_insert_keeps_the_value(string $transport, string $type, mixed $value, mixed $stored): void
    {
        $this->transport = $this->transport($transport, [
            'allow_suspicious_low_cardinality_types' => '1',
            'flatten_nested' => '0',
        ]);
        $this->createTable('transport_insert_value', "v {$type}");
        $this->transport->insert('transport_insert_value', ['v'], [[$value]]);

        static::assertSame(
            [['v' => $stored]],
            iterator_to_array($this->transport->stream('SELECT v FROM transport_insert_value')->rows),
        );
    }

    #[DataProvider('refused_values')]
    public function test_insert_refuses_a_value_that_the_column_cannot_hold(
        string $transport,
        string $type,
        mixed $value,
    ): void {
        $this->transport = $this->transport($transport, [
            'allow_suspicious_low_cardinality_types' => '1',
            'flatten_nested' => '0',
        ]);
        $this->createTable('transport_insert_refused', "the_col {$type}");

        try {
            $this->transport->insert('transport_insert_refused', ['the_col'], [[$value]]);
            static::fail('The value was accepted.');
        } catch (QueryException $exception) {
            static::assertStringContainsString('the_col', explode(' Query: ', $exception->getMessage())[0]);
        }

        static::assertSame(
            [['n' => '0']],
            iterator_to_array($this->transport->stream('SELECT count() AS n FROM transport_insert_refused')->rows),
        );
    }

    public function test_insert_into_a_nullable_tuple_with_a_number_over_http(): void
    {
        $this->transport = $this->transport('curl', ['enable_nullable_tuple_type' => '1']);
        $this->tables[] = 'transport_insert_nullable_tuple';
        $this->transport->execute('DROP TABLE IF EXISTS transport_insert_nullable_tuple');
        $this->transport->execute(
            'CREATE TABLE transport_insert_nullable_tuple (id UInt8, v Nullable(Tuple(a Int32, b Nullable(Int32)))) ENGINE = MergeTree ORDER BY id',
        );
        $this->transport->insert(
            'transport_insert_nullable_tuple',
            ['id', 'v'],
            [
                [1, ['a' => 1, 'b' => null]],
                [2, null],
            ],
        );

        static::assertSame(
            [['v' => ['a' => 1, 'b' => null]], ['v' => null]],
            iterator_to_array($this->transport->stream(
                'SELECT v FROM transport_insert_nullable_tuple ORDER BY id',
            )->rows),
        );

        $this->expectException(QueryException::class);
        $this->expectExceptionCode(349);

        $this->transport->insert('transport_insert_nullable_tuple', ['id', 'v'], [[3, ['a' => null, 'b' => 1]]]);
    }

    #[DataProviderExternal(TransportsContext::class, 'transports')]
    public function test_insert_by_a_user_with_only_the_insert_grant(string $transport): void
    {
        $this->transport = $this->transport($transport);
        $this->createTable('transport_insert_grant', 'id UInt8');
        $user = 'flow_insert_' . bin2hex(random_bytes(8));

        try {
            $this->transport->execute("CREATE USER {$user} IDENTIFIED BY 'insert-only'");
            $this->transport->execute("GRANT INSERT ON transport_insert_grant TO {$user}");
            $parameters = $this->transport->parameters()->withUser($user)->withPassword('insert-only');
            $limited = $transport === 'extension'
                ? clickhouse_extension_transport($parameters)
                : clickhouse_curl_transport($parameters);

            static::assertSame(1, $limited->insert('transport_insert_grant', ['id'], [[1]])->writtenRows);

            $this->expectException(QueryException::class);
            $this->expectExceptionCode(497);

            $limited->stream('SELECT id FROM transport_insert_grant');
        } finally {
            $this->transport->execute("DROP USER IF EXISTS {$user}");
        }
    }

    #[DataProviderExternal(TransportsContext::class, 'transports')]
    public function test_insert_into_a_geometry_column(string $transport): void
    {
        $this->transport = $this->transport($transport);
        $this->createTable('transport_insert_geometry', 'shape Geometry');

        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessageIsOrContains('Column "shape" has the type Geometry, and insert() cannot write it');

        $this->transport->insert('transport_insert_geometry', ['shape'], [[[1.5, 2.5]]]);
    }

    /**
     * @return Generator<string, list<mixed>>
     */
    public static function misplaced_dates(): Generator
    {
        $date = new DateTimeImmutable('2026-07-15 01:02:03.5 UTC');

        yield from TransportsContext::withCases([
            'text' => ['String', 'text', $date],
            'text in an array' => ['Array(String)', ['text'], [$date]],
            'text in a tuple' => [
                'Tuple(a DateTime, b String)',
                ['a' => $date, 'b' => 'text'],
                ['a' => $date, 'b' => $date],
            ],
            'number' => ['UInt8', 1, $date],
        ], [
            'variant' => ['Variant(DateTime, String)', 'text', $date],
            'json' => ['JSON', ['a' => ['b' => 'text']], ['a' => ['b' => $date]]],
        ]);
    }

    #[DataProvider('misplaced_dates')]
    public function test_insert_refuses_a_date_object_at_a_place_of_no_date_type(
        string $transport,
        string $type,
        mixed $value,
        mixed $misplaced,
    ): void {
        $this->createTable('transport_insert_misplaced_date', "id UInt8, v {$type}");

        try {
            $this->transport($transport)->insert(
                'transport_insert_misplaced_date',
                ['id', 'v'],
                [[1, $value], [2, $misplaced]],
            );
            static::fail('The date object was accepted.');
        } catch (InvalidArgumentException $exception) {
            static::assertStringStartsWith(
                'Row 2 for ClickHouse table "transport_insert_misplaced_date" has a date object in column "v" of type ',
                $exception->getMessage(),
            );
        }

        static::assertSame(
            0,
            $this->client('curl')->fetchScalarInt('SELECT count() FROM transport_insert_misplaced_date'),
        );
    }

    #[DataProviderExternal(TransportsContext::class, 'transports')]
    public function test_insert_of_a_map_with_the_key_of_a_date_object(string $transport): void
    {
        $this->createTable('transport_insert_date_key', 'v Map(String, String)');
        $this->transport($transport)->insert('transport_insert_date_key', ['v'], [[['timezone_type' => '3']]]);

        static::assertSame(
            [['v' => ['timezone_type' => '3']]],
            $this->client('curl')->fetchAll('SELECT v FROM transport_insert_date_key'),
        );
    }

    #[DataProviderExternal(TransportsContext::class, 'transports')]
    public function test_insert_into_a_table_that_does_not_exist(string $transport): void
    {
        $this->expectException(QueryException::class);
        $this->expectExceptionCode(60);

        $this->transport($transport)->insert('transport_no_table', ['id'], [[1]]);
    }

    #[DataProviderExternal(TransportsContext::class, 'transports')]
    public function test_insert_into_a_column_that_does_not_exist(string $transport): void
    {
        $this->transport = $this->transport($transport);
        $this->createTable('transport_insert_column', 'id UInt8, name String');

        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessageIs('Table "transport_insert_column" has no column "nope". Its columns: id, name.');

        $this->transport->insert('transport_insert_column', ['id', 'nope'], [[1, 2]]);
    }

    #[DataProviderExternal(TransportsContext::class, 'transports')]
    public function test_insert_of_a_list_for_a_named_tuple_and_for_a_map_stores_one_result(string $transport): void
    {
        // the extension carries no Map with a tuple value
        $key = $transport === 'curl' ? 'k' : 0;
        $named = $transport === 'curl' ? "{'k':(1,2)}" : '[(1,2)]';
        $this->createTable(
            'transport_insert_lists',
            'id UInt8, pair Tuple(a UInt8, b UInt8), numbers Map(UInt8, UInt8), maps Array(Map(UInt8, UInt8)), inner Tuple(m Map(String, UInt8), n UInt8), named '
            . ($transport === 'curl' ? 'Map(String, Tuple(a UInt8, b UInt8))' : 'Array(Tuple(a UInt8, b UInt8))'),
        );

        $this->client($transport)->insert(
            'transport_insert_lists',
            ['id', 'pair', 'numbers', 'maps', 'inner', 'named'],
            [
                [1, [1, 2], [7], [[7], []], [[], 1], [$key => [1, 2]]],
                [
                    2,
                    ['a' => 1, 'b' => 2],
                    [3 => 7],
                    [[3 => 7], []],
                    ['m' => [], 'n' => 1],
                    [$key => ['a' => 1, 'b' => 2]],
                ],
            ],
        );

        static::assertSame(
            [
                [
                    'id' => 1,
                    'pair' => '(1,2)',
                    'numbers' => '{0:7}',
                    'maps' => '[{0:7},{}]',
                    'inner' => '({},1)',
                    'named' => $named,
                ],
                [
                    'id' => 2,
                    'pair' => '(1,2)',
                    'numbers' => '{3:7}',
                    'maps' => '[{3:7},{}]',
                    'inner' => '({},1)',
                    'named' => $named,
                ],
            ],
            $this->client('curl')->fetchAll(
                'SELECT id, toString(pair) AS pair, toString(numbers) AS numbers, toString(maps) AS maps, toString(inner) AS inner, toString(named) AS named FROM transport_insert_lists ORDER BY id',
            ),
        );
    }

    #[DataProviderExternal(TransportsContext::class, 'transports')]
    public function test_a_map_is_a_parameter_of_the_client(string $transport): void
    {
        static::assertSame(7, $this->client($transport)->fetchScalarInt("SELECT {m:Map(String, UInt64)}['k']", ['m' => [
            'k' => 7,
        ]]));
    }

    #[DataProviderExternal(TransportsContext::class, 'transports')]
    public function test_insert_of_a_date_inside_a_container_stores_what_a_column_of_the_type_stores(
        string $transport,
    ): void {
        $date = new DateTimeImmutable('2026-07-15 01:34:56.123456', new DateTimeZone('Europe/Warsaw'));
        // the extension carries no Map with a date value
        $key = $transport === 'curl' ? 'k' : 0;
        $this->createTable(
            'transport_insert_nested_dates',
            'id UInt8, instant3 DateTime64(3), instant6 DateTime64(6), day Date, time DateTime, instants Array(DateTime64(3)), days Array(Nullable(Date)), pair Tuple(Date, DateTime), named '
            . ($transport === 'curl' ? 'Map(String, DateTime64(6))' : 'Array(DateTime64(6))')
            . ', pairs Array(Tuple(String, DateTime)), agg_time SimpleAggregateFunction(max, DateTime), agg_day SimpleAggregateFunction(max, Date)',
        );

        $this->client($transport)->insert(
            'transport_insert_nested_dates',
            [
                'id',
                'instant3',
                'instant6',
                'day',
                'time',
                'instants',
                'days',
                'pair',
                'named',
                'pairs',
                'agg_time',
                'agg_day',
            ],
            [
                [
                    1,
                    $date,
                    $date,
                    $date,
                    $date,
                    [$date],
                    [$date, null],
                    [$date, $date],
                    [$key => $date],
                    [['a', $date]],
                    $date,
                    $date,
                ],
                [
                    2,
                    '2026-07-14 23:34:56.123',
                    '2026-07-14 23:34:56.123456',
                    '2026-07-15',
                    '2026-07-14 23:34:56',
                    ['2026-07-14 23:34:56.123'],
                    ['2026-07-15', null],
                    ['2026-07-15', '2026-07-14 23:34:56'],
                    [$key => '2026-07-14 23:34:56.123456'],
                    [['a', '2026-07-14 23:34:56']],
                    '2026-07-14 23:34:56',
                    '2026-07-15',
                ],
            ],
        );

        static::assertSame([
            ['id' => 1, 'instant' => '2026-07-14 23:34:56.123456', 'date' => '2026-07-15', 'same' => 1],
            ['id' => 2, 'instant' => '2026-07-14 23:34:56.123456', 'date' => '2026-07-15', 'same' => 1],
        ], $this->client('curl')->fetchAll(
            'SELECT id, toString(instant6) AS instant, toString(day) AS date, toUInt8(instants = [instant3] AND days = [day, NULL] AND pair = (day, time) AND named = '
            . ($transport === 'curl' ? "map('k', instant6)" : '[instant6]')
            . " AND pairs = [('a', time)] AND agg_time = time AND agg_day = day) AS same FROM transport_insert_nested_dates ORDER BY id",
        ));
    }

    /**
     * @param null|bool|float|int|list<mixed>|string $value
     */
    #[DataProvider('parameters')]
    public function test_parameter(string $transport, string $type, mixed $value, mixed $expected): void
    {
        static::assertSame(
            [['v' => $expected]],
            iterator_to_array($this->transport($transport)->stream("SELECT {v:{$type}} AS v", ['v' => $value])->rows),
        );
    }

    #[DataProvider('date_time_parameters')]
    public function test_date_time_parameter_keeps_the_instant(string $transport, string $type, string $expected): void
    {
        static::assertSame(
            [['v' => $expected]],
            iterator_to_array($this->transport($transport)->stream("SELECT {v:{$type}} AS v", [
                'v' => new DateTimeImmutable('2026-07-15 12:34:56.123456', new DateTimeZone('Europe/Warsaw')),
            ])->rows),
        );
    }

    #[DataProviderExternal(TransportsContext::class, 'transports')]
    public function test_a_parameter_without_a_name(string $transport): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessageIsOrContains(
            "A query parameter has no name. Pass each value by the name of its placeholder, for example ['a' => 5] for {a:Int32}.",
        );

        // @mago-expect analysis:invalid-argument
        iterator_to_array($this->transport($transport)->stream('SELECT {a:Int32}', [5])->rows);
    }

    /**
     * @param null|list<string>|string $value
     */
    #[DataProvider('date_text_parameters')]
    public function test_date_text_parameter(
        string $transport,
        string $type,
        array|string|null $value,
        mixed $expected,
    ): void {
        static::assertSame(
            [['v' => $expected]],
            iterator_to_array($this->transport($transport)->stream("SELECT {v:{$type}} AS v", ['v' => $value])->rows),
        );
    }

    #[DataProviderExternal(TransportsContext::class, 'transports')]
    public function test_parameter_of_50_kilobytes(string $transport): void
    {
        $value = str_repeat('ab', 25_000);

        static::assertSame(
            [['v' => $value]],
            iterator_to_array($this->transport($transport)->stream('SELECT {v:String} AS v', ['v' => $value])->rows),
        );
    }

    #[DataProviderExternal(TransportsContext::class, 'transports')]
    public function test_statement_without_a_result(string $transport): void
    {
        $result = $this->transport($transport)->stream('SET max_threads = 1');

        static::assertSame([], $result->columns);
        static::assertSame([], iterator_to_array($result->rows));
    }

    #[DataProviderExternal(TransportsContext::class, 'transports')]
    public function test_stream_of_a_query_that_starts_with_from_has_its_columns_without_a_row(string $transport): void
    {
        $result = $this->transport($transport)->stream('FROM system.one SELECT dummy WHERE dummy = 1');

        static::assertSame([['name' => 'dummy', 'type' => 'UInt8']], $result->columns);
        static::assertSame([], iterator_to_array($result->rows));
    }

    #[DataProviderExternal(TransportsContext::class, 'transports')]
    public function test_stream_of_describe_table_has_text_columns(string $transport): void
    {
        $this->transport = $this->transport($transport);
        $this->tables[] = 'transport_described';
        $this->transport->execute('DROP TABLE IF EXISTS transport_described');
        $this->transport->execute(
            "CREATE TABLE transport_described (id UInt64, at DateTime DEFAULT now() COMMENT 'when', note String TTL at + INTERVAL 1 DAY) ENGINE = MergeTree ORDER BY id",
        );

        $result = $this->transport->stream('DESCRIBE TABLE transport_described');

        static::assertSame(
            [
                ['name' => 'name', 'type' => 'String'],
                ['name' => 'type', 'type' => 'String'],
                ['name' => 'default_type', 'type' => 'String'],
                ['name' => 'default_expression', 'type' => 'String'],
                ['name' => 'comment', 'type' => 'String'],
                ['name' => 'codec_expression', 'type' => 'String'],
                ['name' => 'ttl_expression', 'type' => 'String'],
            ],
            $result->columns,
        );
        static::assertSame(
            [
                [
                    'name' => 'id',
                    'type' => 'UInt64',
                    'default_type' => '',
                    'default_expression' => '',
                    'comment' => '',
                    'codec_expression' => '',
                    'ttl_expression' => '',
                ],
                [
                    'name' => 'at',
                    'type' => 'DateTime',
                    'default_type' => 'DEFAULT',
                    'default_expression' => 'now()',
                    'comment' => 'when',
                    'codec_expression' => '',
                    'ttl_expression' => '',
                ],
                [
                    'name' => 'note',
                    'type' => 'String',
                    'default_type' => '',
                    'default_expression' => '',
                    'comment' => '',
                    'codec_expression' => '',
                    'ttl_expression' => 'at + toIntervalDay(1)',
                ],
            ],
            iterator_to_array($result->rows, false),
        );
    }

    #[DataProviderExternal(TransportsContext::class, 'transports')]
    public function test_stream_of_an_explain_of_a_query_has_its_columns_without_a_row(string $transport): void
    {
        $this->transport = $this->transport($transport);
        $this->createTable('transport_explain', 'id UInt64');

        $result = $this->transport->stream('EXPLAIN ESTIMATE SELECT * FROM transport_explain');

        static::assertSame(
            [
                ['name' => 'database', 'type' => 'String'],
                ['name' => 'table', 'type' => 'String'],
                ['name' => 'parts', 'type' => 'UInt64'],
                ['name' => 'rows', 'type' => 'UInt64'],
                ['name' => 'marks', 'type' => 'UInt64'],
            ],
            $result->columns,
        );
        static::assertSame([], iterator_to_array($result->rows, false));
    }

    #[DataProviderExternal(TransportsContext::class, 'transports')]
    public function test_stream_of_an_explain_of_a_statement_that_writes_has_one_text_column(string $transport): void
    {
        $result = $this->transport($transport)->stream(
            'EXPLAIN AST CREATE TABLE transport_never_created (id UInt8) ENGINE = Memory',
        );

        static::assertSame([['name' => 'explain', 'type' => 'String']], $result->columns);
        static::assertStringContainsString(
            'CreateQuery',
            (string) iterator_to_array($result->rows, false)[0]['explain'],
        );
    }

    #[DataProviderExternal(TransportsContext::class, 'transports')]
    public function test_stream_keeps_exact_values(string $transport): void
    {
        $this->transport = $this->transport($transport);
        $this->createTable(
            'transport_values',
            'id UInt64, price Decimal(18, 2), ratio Float64, tags Map(String, Int64)',
        );
        $this->transport->execute(
            "INSERT INTO transport_values VALUES (18446744073709551615, 1234567890123456.78, 5, {'a': 1})",
        );

        $result = $this->transport->stream('SELECT * FROM transport_values');

        static::assertSame(
            [
                ['name' => 'id', 'type' => 'UInt64'],
                ['name' => 'price', 'type' => 'Decimal(18, 2)'],
                ['name' => 'ratio', 'type' => 'Float64'],
                ['name' => 'tags', 'type' => 'Map(String, Int64)'],
            ],
            $result->columns,
        );
        static::assertSame(
            [['id' => '18446744073709551615', 'price' => '1234567890123456.78', 'ratio' => 5.0, 'tags' => ['a' => 1]]],
            iterator_to_array($result->rows),
        );
    }

    #[DataProviderExternal(TransportsContext::class, 'transports')]
    public function test_stream_without_rows(string $transport): void
    {
        $result = $this->transport($transport)->stream('SELECT 1 AS id WHERE 0');

        static::assertSame([['name' => 'id', 'type' => 'UInt8']], $result->columns);
        static::assertSame([], iterator_to_array($result->rows));
    }

    #[DataProvider('queries_with_two_columns_of_one_name')]
    public function test_two_columns_with_one_name(string $transport, string $sql, string $name): void
    {
        $this->expectException(QueryException::class);
        $this->expectExceptionMessageIsOrContains(
            "The query returns two columns named \"{$name}\". Give each column its own name with AS.",
        );

        $this->transport($transport)->stream($sql);
    }

    #[DataProviderExternal(TransportsContext::class, 'transports')]
    public function test_two_streams_in_turns(string $transport): void
    {
        $this->transport = $this->transport($transport);
        $first = $this->transport->stream('SELECT toUInt32(number) AS n FROM numbers(3)')->rows;
        $second = $this->transport->stream('SELECT toUInt32(number + 10) AS n FROM numbers(3)')->rows;
        $values = [];

        while ($first->valid() && $second->valid()) {
            $values[] = $first->current()['n'];
            $values[] = $second->current()['n'];
            $first->next();
            $second->next();
        }

        static::assertSame([0, 10, 1, 11, 2, 12], $values);
    }
}
