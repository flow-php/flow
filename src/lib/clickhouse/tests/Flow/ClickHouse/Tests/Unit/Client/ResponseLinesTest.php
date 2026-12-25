<?php

declare(strict_types=1);

namespace Flow\ClickHouse\Tests\Unit\Client;

use Flow\ClickHouse\Client\ResponseLines;
use Flow\ClickHouse\Exception\QueryException;
use PHPUnit\Framework\Attributes\TestWith;
use PHPUnit\Framework\TestCase;

use function array_push;
use function Flow\ClickHouse\DSL\clickhouse_curl_options;
use function iterator_to_array;
use function memory_get_usage;
use function str_repeat;
use function str_split;

final class ResponseLinesTest extends TestCase
{
    private const string FAILURE = "\r\n__exception__\r\nrnwwtwmizirgnlnz\r\nCode: 395. DB::Exception: Value passed to 'throwIf' function is non-zero: while executing 'FUNCTION throwIf(equals(__table1.number, 500000_UInt32) :: 0) -> throwIf(equals(__table1.number, 500000_UInt32)) UInt8 : 1'. (FUNCTION_THROW_IF_VALUE_IS_NON_ZERO) (version 26.8.74.6 (official build))\n291 rnwwtwmizirgnlnz\r\n__exception__\r\n";

    private const string FAILED_INSERT = <<<'BODY'
        Code: 27. DB::Exception: Cannot parse input: expected '"' before: 'abc"]\n': (while reading the value of key a): (at row 2)
        : 
        Row 1:
        Column 0,   name: b, type: String, parsed text: "<DOUBLE QUOTE>ok<DOUBLE QUOTE>"
        Column 1,   name: a, type: UInt8,  parsed text: "3"

        Row 2:
        Column 0,   name: b, type: String, parsed text: "<DOUBLE QUOTE>x<DOUBLE QUOTE>"
        Column 1,   name: a, type: UInt8,  parsed text: "<DOUBLE QUOTE>"ERROR
        Code: 27. DB::Exception: Cannot parse input: expected '"' before: 'abc"]\n': (while reading the value of key a). (CANNOT_PARSE_INPUT_ASSERTION_FAILED) (version 26.8.74.6 (official build))

        : While executing WaitForAsyncInsert. (CANNOT_PARSE_INPUT_ASSERTION_FAILED) (version 26.8.74.6 (official build))
        BODY;

    /**
     * @param positive-int $chunkSize
     */
    #[TestWith([1])]
    #[TestWith([1024])]
    public function test_lines_do_not_depend_on_the_chunks(int $chunkSize): void
    {
        $response = new ResponseLines('http://localhost:8123', 'SELECT 1');
        $lines = [];

        foreach (str_split("[\"a\"]\n[\"UInt8\"]\n[1]\n", $chunkSize) as $chunk) {
            $response->append($chunk);
            array_push($lines, ...iterator_to_array($response->lines(200), false));
        }

        static::assertSame(['["a"]', '["UInt8"]', '[1]'], $lines);
    }

    public function test_a_line_comes_only_after_its_end(): void
    {
        $response = new ResponseLines('http://localhost:8123', 'SELECT 1');

        $response->append("[1]\n[2");
        static::assertSame(['[1]'], iterator_to_array($response->lines(200), false));

        $response->append('3]');
        static::assertSame([], iterator_to_array($response->lines(200), false));

        $response->append("\n");
        static::assertSame(['[23]'], iterator_to_array($response->lines(200), false));
    }

    public function test_a_new_generator_continues_after_the_last_read_line(): void
    {
        $response = new ResponseLines('http://localhost:8123', 'SELECT 1');
        $response->append("[1]\n[2]\n[3]\n");

        foreach ($response->lines(200) as $line) {
            static::assertSame('[1]', $line);

            break;
        }

        static::assertSame(['[2]', '[3]'], iterator_to_array($response->lines(200), false));
    }

    /**
     * @param positive-int $chunkSize
     */
    #[TestWith([1])]
    #[TestWith([1024])]
    public function test_no_line_comes_from_the_failure_block(int $chunkSize): void
    {
        $response = new ResponseLines('http://localhost:8123', 'SELECT 1');
        $lines = [];

        foreach (str_split("[0]\n[0]\n" . self::FAILURE, $chunkSize) as $chunk) {
            $response->append($chunk);
            array_push($lines, ...iterator_to_array($response->lines(200), false));
        }

        static::assertSame(['[0]', '[0]'], $lines);
    }

    public function test_a_row_that_the_failure_block_cuts_in_two_is_not_a_line(): void
    {
        $response = new ResponseLines('http://localhost:8123', 'SELECT 1');
        $response->append("[\"a\"]\n[\"b" . self::FAILURE);

        static::assertSame(['["a"]'], iterator_to_array($response->lines(200), false));
    }

    public function test_a_row_with_the_text_of_the_marker_is_a_line(): void
    {
        $response = new ResponseLines('http://localhost:8123', 'SELECT 1');
        $response->append("[\"__exception__\"]\n[\"\\r\\n__exception__\\r\\n\"]\n");

        static::assertSame(
            ['["__exception__"]', '["\r\n__exception__\r\n"]'],
            iterator_to_array($response->lines(200), false),
        );

        $response->finish(200, 0, true, 2, clickhouse_curl_options(), null);
    }

    public function test_the_rows_of_a_refused_response_are_not_kept_in_memory(): void
    {
        $response = new ResponseLines('http://localhost:8123', 'SELECT 1');
        $chunk = str_repeat('["' . str_repeat('x', 97) . "\"]\n", 1_000);
        $before = memory_get_usage();

        for ($i = 0; $i < 20; $i++) {
            $response->append($chunk);
            static::assertSame([], iterator_to_array($response->lines(500), false));
        }

        static::assertLessThan(300_000, memory_get_usage() - $before);
    }

    /**
     * @param positive-int $chunkSize
     */
    #[TestWith([1])]
    #[TestWith([1024])]
    public function test_a_failure_after_rows(int $chunkSize): void
    {
        $response = new ResponseLines('http://localhost:8123', 'SELECT throwIf(number = 2) FROM numbers(3)');

        foreach (str_split("[0]\n[0]\n" . self::FAILURE, $chunkSize) as $chunk) {
            $response->append($chunk);
            iterator_to_array($response->lines(200), false);
        }

        try {
            $response->finish(200, 18, true, 2, clickhouse_curl_options(), 'id-1');
            static::fail('The failure block has to be an error');
        } catch (QueryException $e) {
            static::assertSame(395, $e->getCode());
            static::assertSame('id-1', $e->queryId);
            static::assertSame(
                "ClickHouse stopped the query after 2 rows (code 395): Value passed to 'throwIf' function is non-zero: while executing 'FUNCTION throwIf(equals(__table1.number, 500000_UInt32) :: 0) -> throwIf(equals(__table1.number, 500000_UInt32)) UInt8 : 1'. (FUNCTION_THROW_IF_VALUE_IS_NON_ZERO) (version 26.8.74.6 (official build)). The rows before the failure are already delivered. Query: SELECT throwIf(number = 2) FROM numbers(3)",
                $e->getMessage(),
            );
        }
    }

    #[TestWith([400, 'Code: 62. DB::Exception: Syntax error. (SYNTAX_ERROR)', 62])]
    #[TestWith([401, 'Code: 194. DB::Exception: default: Authentication failed. (REQUIRED_PASSWORD)', 194])]
    #[TestWith([404, 'Code: 81. DB::Exception: Database nope does not exist. (UNKNOWN_DATABASE)', 81])]
    public function test_a_refused_query(int $status, string $body, int $code): void
    {
        $response = new ResponseLines('http://localhost:8123', 'SELEC 1');
        $response->append($body . "\n");

        static::assertSame([], iterator_to_array($response->lines($status), false));

        $this->expectException(QueryException::class);
        $this->expectExceptionCode($code);
        $this->expectExceptionMessageIsOrContains('ClickHouse refused the query (code ' . $code . '): ');

        $response->finish($status, 0, true, 0, clickhouse_curl_options(), null);
    }

    /**
     * @param positive-int $chunkSize
     */
    #[TestWith([1])]
    #[TestWith([1_000_000])]
    public function test_a_refused_query_with_rows_before_the_message(int $chunkSize): void
    {
        $response = new ResponseLines('http://localhost:8123', 'SELECT 1');

        foreach (str_split(
            str_repeat("[\"secret\"]\n", 1_000) . "Code: 395. DB::Exception: Stopped.\n",
            $chunkSize,
        ) as $chunk) {
            $response->append($chunk);
            static::assertSame([], iterator_to_array($response->lines(500), false));
        }

        $this->expectExceptionObject(QueryException::refused(
            500,
            'Code: 395. DB::Exception: Stopped.',
            'SELECT 1',
            null,
        ));

        $response->finish(500, 0, true, 0, clickhouse_curl_options(), null);
    }

    public function test_a_refused_insert_keeps_only_the_last_server_message(): void
    {
        $response = new ResponseLines('http://localhost:8123', 'INSERT INTO t (b, a) FORMAT JSONCompactEachRow');
        $response->append(self::FAILED_INSERT);

        try {
            $response->finish(400, 0, true, 0, clickhouse_curl_options(), null);
            static::fail('Status 400 has to be an error');
        } catch (QueryException $e) {
            static::assertSame(27, $e->getCode());
            static::assertStringStartsWith(
                "ClickHouse refused the query (code 27): Cannot parse input: expected '\"' before: 'abc\"]\\n': (while reading the value of key a). (CANNOT_PARSE",
                $e->getMessage(),
            );
            static::assertStringNotContainsString('Row 1', $e->getMessage());
            static::assertStringNotContainsString('parsed text', $e->getMessage());
        }
    }

    public function test_a_refused_query_without_a_server_message(): void
    {
        $response = new ResponseLines('http://localhost:8123', 'SELECT 1');
        $response->append("<html>\n<h1>502 Bad Gateway</h1>\n" . str_repeat("<p>proxy</p>\n", 1_000));

        static::assertSame([], iterator_to_array($response->lines(502), false));

        $this->expectException(QueryException::class);
        $this->expectExceptionCode(0);
        $this->expectExceptionMessageIsOrContains(
            "(code 0): HTTP status 502: <html>\n<h1>502 Bad Gateway</h1>\n<p>proxy</p>",
        );

        $response->finish(502, 0, true, 0, clickhouse_curl_options(), null);
    }

    public function test_a_status_other_than_200_comes_before_the_curl_error(): void
    {
        $response = new ResponseLines('http://localhost:8123', 'SELECT 1');
        $response->append('Code: 62. DB::Exception: Syntax error.');

        $this->expectException(QueryException::class);
        $this->expectExceptionCode(62);

        $response->finish(400, 18, true, 0, clickhouse_curl_options(), null);
    }

    public function test_a_cut_after_rows(): void
    {
        $response = new ResponseLines('http://localhost:8123', 'SELECT 1');
        $response->append("[1]\n[2]\n");
        iterator_to_array($response->lines(200), false);

        $this->expectException(QueryException::class);
        $this->expectExceptionCode(0);
        $this->expectExceptionMessageIsOrContains('was cut after 2 rows: curl error 18 (');

        $response->finish(200, 18, true, 2, clickhouse_curl_options(), null);
    }

    #[TestWith([0, false, 'Cannot connect to ClickHouse at http://localhost:8123: curl error 7 ('])]
    #[TestWith([100, true, 'was cut after 0 rows: curl error 7 ('])]
    public function test_a_curl_error_before_the_response(int $status, bool $connected, string $message): void
    {
        $this->expectException(QueryException::class);
        $this->expectExceptionCode(0);
        $this->expectExceptionMessageIsOrContains($message);

        new ResponseLines('http://localhost:8123', 'SELECT 1')->finish(
            $status,
            7,
            $connected,
            0,
            clickhouse_curl_options(),
            null,
        );
    }

    #[TestWith([false, 1_000, 0, 'within 1000 ms', 'withConnectTimeout()'])]
    #[TestWith([false, 1_000, 1_000, 'within 1000 ms', 'withConnectTimeout()'])]
    #[TestWith([false, 1_000, 2_000, 'within 1000 ms', 'withConnectTimeout()'])]
    #[TestWith([false, 1_000, 999, 'within 999 ms', 'withTimeout()'])]
    #[TestWith([true, 1_000, 2_000, 'within 2000 ms', 'withTimeout()'])]
    #[TestWith([false, 0, 2_000, 'within 2000 ms', 'withTimeout()'])]
    public function test_a_timeout_names_the_option_to_change(
        bool $connected,
        int $connectTimeoutMs,
        int $timeoutMs,
        string $limit,
        string $option,
    ): void {
        try {
            new ResponseLines('http://localhost:8123', 'SELECT 1')->finish(
                0,
                28,
                $connected,
                0,
                clickhouse_curl_options()->withConnectTimeout($connectTimeoutMs)->withTimeout($timeoutMs),
                null,
            );
            static::fail('Curl result 28 has to be an error');
        } catch (QueryException $e) {
            static::assertStringContainsString($limit, $e->getMessage());
            static::assertStringContainsString($option, $e->getMessage());
        }
    }

    public function test_a_connect_timeout_without_a_limit_of_the_client(): void
    {
        $this->expectException(QueryException::class);
        $this->expectExceptionMessageIsOrContains(
            'Cannot connect to ClickHouse at http://localhost:8123: curl error 28 (',
        );

        new ResponseLines('http://localhost:8123', 'SELECT 1')->finish(
            0,
            28,
            false,
            0,
            clickhouse_curl_options()->withConnectTimeout(0),
            null,
        );
    }

    #[TestWith(["[1]\n[2"])]
    #[TestWith(["[1]\n\r\n__exception__\r\n"])]
    public function test_an_incomplete_body_without_a_curl_error_is_a_cut(string $body): void
    {
        $response = new ResponseLines('http://localhost:8123', 'SELECT 1');
        $response->append($body);

        static::assertSame(['[1]'], iterator_to_array($response->lines(200), false));

        $this->expectException(QueryException::class);
        $this->expectExceptionMessageIsOrContains('was cut after 1 rows: the last line has no end');

        $response->finish(200, 0, true, 1, clickhouse_curl_options(), null);
    }

    #[TestWith([''])]
    #[TestWith(["[1]\n[2]\n"])]
    public function test_a_complete_response(string $body): void
    {
        $response = new ResponseLines('http://localhost:8123', 'SELECT 1');
        $response->append($body);
        iterator_to_array($response->lines(200), false);

        $response->finish(200, 0, true, 2, clickhouse_curl_options(), null);

        static::assertSame([], iterator_to_array($response->lines(200), false));
    }
}
