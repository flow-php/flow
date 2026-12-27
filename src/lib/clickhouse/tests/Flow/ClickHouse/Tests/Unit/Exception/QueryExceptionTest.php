<?php

declare(strict_types=1);

namespace Flow\ClickHouse\Tests\Unit\Exception;

use Flow\ClickHouse\Exception\QueryException;
use JsonException;
use PHPUnit\Framework\Attributes\TestWith;
use PHPUnit\Framework\TestCase;
use RuntimeException;

use function curl_strerror;
use function str_repeat;

final class QueryExceptionTest extends TestCase
{
    public function test_refused(): void
    {
        $e = QueryException::refused(
            400,
            "Code: 62. DB::Exception: Syntax error: failed at position 1 (SELEC).\n",
            'SELEC 1',
            'id-1',
        );

        static::assertInstanceOf(RuntimeException::class, $e);
        static::assertSame(62, $e->getCode());
        static::assertSame('id-1', $e->queryId);
        static::assertSame(
            'ClickHouse refused the query (code 62): Syntax error: failed at position 1 (SELEC). Query: SELEC 1',
            $e->getMessage(),
        );
    }

    public function test_the_text_of_the_server_is_whole_and_without_additions(): void
    {
        $text = str_repeat('x', 3_000) . '. Query: SELECT 2. (TIMEOUT_EXCEEDED)';

        static::assertSame(
            $text,
            QueryException::refused(400, "Code: 159. DB::Exception: {$text}\n", 'SELECT 1', null)->serverMessage,
        );
        static::assertSame(
            $text,
            QueryException::stopped("Code: 159. DB::Exception: {$text}\n", 1, 'SELECT 1', null)->serverMessage,
        );
        static::assertSame('Killed.', QueryException::stopped("Killed.\r\n", 1, 'SELECT 1', null)->serverMessage);
    }

    public function test_an_error_that_is_not_from_the_server_has_no_text_of_the_server(): void
    {
        static::assertNull(QueryException::refused(502, '<html>', 'SELECT 1', null)->serverMessage);
        static::assertNull(QueryException::cannotConnect('http://localhost:8123', 7, 'SELECT 1')->serverMessage);
    }

    #[TestWith(['', 'HTTP status 502. Query'])]
    #[TestWith(["<html>\n", 'HTTP status 502: <html>. Query'])]
    public function test_refused_without_a_server_message(string $body, string $message): void
    {
        $e = QueryException::refused(502, $body, 'SELECT 1', null);

        static::assertSame(0, $e->getCode());
        static::assertNull($e->queryId);
        static::assertSame('ClickHouse refused the query (code 0): ' . $message . ': SELECT 1', $e->getMessage());
    }

    public function test_refused_without_a_server_message_has_only_the_start_of_the_body(): void
    {
        static::assertSame(
            'ClickHouse refused the query (code 0): HTTP status 502: ' . str_repeat('x', 199) . ' ... Query: SELECT 1',
            QueryException::refused(
                502,
                str_repeat('x', 199) . 'ł' . str_repeat('x', 100),
                'SELECT 1',
                null,
            )->getMessage(),
        );
    }

    /**
     * @param non-negative-int $length
     */
    #[TestWith([2_000, '.'])]
    #[TestWith([2_001, ' ...'])]
    public function test_a_long_server_message_is_cut(int $length, string $end): void
    {
        $body = 'Code: 27. DB::Exception: ' . str_repeat('x', $length);
        $message = str_repeat('x', 2_000) . $end;

        static::assertSame(
            'ClickHouse refused the query (code 27): ' . $message . ' Query: SELECT 1',
            QueryException::refused(400, $body, 'SELECT 1', null)->getMessage(),
        );
        static::assertStringStartsWith(
            'ClickHouse stopped the query after 1 rows (code 27): ' . $message . ' The rows',
            QueryException::stopped($body, 1, 'SELECT 1', null)->getMessage(),
        );
    }

    /**
     * @param non-negative-int $length
     */
    #[TestWith([1_000, ''])]
    #[TestWith([1_001, ' ...'])]
    public function test_a_long_query_is_cut(int $length, string $end): void
    {
        static::assertStringEndsWith(
            'the native port. Query: ' . str_repeat('x', 1_000) . $end,
            QueryException::cannotConnect('http://localhost:8123', 7, str_repeat('x', $length))->getMessage(),
        );
    }

    public function test_a_long_query_is_not_cut_inside_a_character(): void
    {
        static::assertStringEndsWith(
            'Query: ' . str_repeat('x', 999) . ' ...',
            QueryException::cannotConnect('http://localhost:8123', 7, str_repeat('x', 999) . 'łx')->getMessage(),
        );
    }

    public function test_stopped(): void
    {
        $e = QueryException::stopped('Code: 395. DB::Exception: Value is non-zero', 499_000, 'SELECT 1', 'id-1');

        static::assertSame(395, $e->getCode());
        static::assertSame('id-1', $e->queryId);
        static::assertSame(
            'ClickHouse stopped the query after 499000 rows (code 395): Value is non-zero. The rows before the failure are already delivered. Query: SELECT 1',
            $e->getMessage(),
        );
    }

    public function test_cannot_connect(): void
    {
        $e = QueryException::cannotConnect('http://localhost:8123', 7, 'SELECT 1');

        static::assertSame(0, $e->getCode());
        static::assertNull($e->queryId);
        static::assertSame(
            'Cannot connect to ClickHouse at http://localhost:8123: curl error 7 ('
            . (string) curl_strerror(7)
            . '). Check the URL and use the HTTP port (8123 by default), not the native port. Query: SELECT 1',
            $e->getMessage(),
        );
    }

    #[TestWith(['connect timed out'])]
    #[TestWith(['connect timed out.'])]
    public function test_cannot_connect_to_native_port(string $extensionMessage): void
    {
        $e = QueryException::cannotConnectToNativePort('localhost:9000', $extensionMessage, 'SELECT 1');

        static::assertSame(0, $e->getCode());
        static::assertNull($e->queryId);
        static::assertNull($e->serverMessage);
        static::assertSame(
            'Cannot connect to ClickHouse at localhost:9000: connect timed out. Check the host and use the native port (9000 by default), not the HTTP port. Query: SELECT 1',
            $e->getMessage(),
        );
    }

    #[TestWith(['unsupported column type'])]
    #[TestWith(['unsupported column type.'])]
    public function test_stopped_by_extension(string $extensionMessage): void
    {
        $e = QueryException::stoppedByExtension($extensionMessage, 'SELECT 1', 'id-1');

        static::assertSame(0, $e->getCode());
        static::assertSame('id-1', $e->queryId);
        static::assertNull($e->serverMessage);
        static::assertSame(
            'The clickhouse extension stopped the query: unsupported column type. Query: SELECT 1',
            $e->getMessage(),
        );
    }

    #[TestWith(['unexpected eof'])]
    #[TestWith(['unexpected eof.'])]
    public function test_cut_by_extension(string $extensionMessage): void
    {
        $e = QueryException::cutByExtension($extensionMessage, 1_000, 'SELECT 1', 'id-1');

        static::assertSame(0, $e->getCode());
        static::assertSame('id-1', $e->queryId);
        static::assertNull($e->serverMessage);
        static::assertSame(
            'The clickhouse extension stopped the query after 1000 rows: unexpected eof. The result is not complete. Check that the server runs, then read again. Query: SELECT 1',
            $e->getMessage(),
        );
    }

    #[TestWith(['DB::Exception: Database nope does not exist.'])]
    #[TestWith(['Database nope does not exist.'])]
    public function test_refused_by_server_has_no_exception_prefix_of_the_server(string $serverMessage): void
    {
        $e = QueryException::refusedByServer(81, $serverMessage, 'SELECT 1', null);

        static::assertSame('Database nope does not exist.', $e->serverMessage);
        static::assertSame(
            'ClickHouse refused the query (code 81): Database nope does not exist. Query: SELECT 1',
            $e->getMessage(),
        );
    }

    /**
     * @param non-negative-int $length
     */
    #[TestWith([2_000, '.'])]
    #[TestWith([2_001, ' ...'])]
    public function test_refused_by_server(int $length, string $end): void
    {
        $e = QueryException::refusedByServer(62, str_repeat('x', $length), 'SELEC 1', 'id-1');

        static::assertSame(62, $e->getCode());
        static::assertSame('id-1', $e->queryId);
        static::assertSame(str_repeat('x', $length), $e->serverMessage);
        static::assertSame(
            'ClickHouse refused the query (code 62): ' . str_repeat('x', 2_000) . $end . ' Query: SELEC 1',
            $e->getMessage(),
        );
    }

    /**
     * @param list<string> $columns
     */
    #[TestWith([['id'], 'INSERT INTO `t`', 'Column "id"', ' Query: INSERT INTO `t`'])]
    #[TestWith([['id', 'v'], null, 'One of the columns "id", "v"', ''])]
    public function test_refused_value(array $columns, ?string $query, string $start, string $end): void
    {
        $e = QueryException::refusedValue($columns, 'a bool is no number.', $query, 'id-1');

        static::assertSame(0, $e->getCode());
        static::assertSame('id-1', $e->queryId);
        static::assertNull($e->serverMessage);
        static::assertSame(
            $start . ': a bool is no number. The clickhouse extension refused the value before it sent a row.' . $end,
            $e->getMessage(),
        );
    }

    public function test_refused_value_after_stored_rows_says_how_many_rows_are_stored(): void
    {
        $refusal = QueryException::refusedValue(['id'], 'a bool is no number.', 'INSERT INTO `t`', 'id-1');
        $e = QueryException::refusedValueAfter($refusal, 20_000);

        static::assertSame(
            'Column "id": a bool is no number. The clickhouse extension refused the value. The 20000 rows of the blocks before it are stored. Query: INSERT INTO `t`',
            $e->getMessage(),
        );
        static::assertSame(0, $e->getCode());
        static::assertSame('id-1', $e->queryId);
        static::assertSame($refusal, $e->getPrevious());
    }

    public function test_refused_value_after_no_stored_row_is_the_same_refusal(): void
    {
        $refusal = QueryException::refusedValue(['id'], 'a bool is no number.', null, null);

        static::assertSame($refusal, QueryException::refusedValueAfter($refusal, 0));
    }

    public function test_connect_timed_out(): void
    {
        $e = QueryException::connectTimedOut('http://localhost:8123', 5_000, 'SELECT 1');

        static::assertSame(0, $e->getCode());
        static::assertSame(
            'Cannot connect to ClickHouse at http://localhost:8123 within 5000 ms: curl error 28 ('
            . (string) curl_strerror(28)
            . '). Check the URL, or raise the limit with clickhouse_curl_options()->withConnectTimeout(). Query: SELECT 1',
            $e->getMessage(),
        );
    }

    public function test_timed_out(): void
    {
        $e = QueryException::timedOut('http://localhost:8123', 60_000, 'SELECT 1', 'id-1');

        static::assertSame(0, $e->getCode());
        static::assertSame('id-1', $e->queryId);
        static::assertSame(
            'ClickHouse at http://localhost:8123 did not finish within 60000 ms: curl error 28 ('
            . (string) curl_strerror(28)
            . '). Raise the limit with clickhouse_curl_options()->withTimeout(), or make the query faster. Query: SELECT 1',
            $e->getMessage(),
        );
    }

    public function test_cut_after_rows(): void
    {
        $e = QueryException::cut('http://localhost:8123', 499_000, 18, 'SELECT 1', 'id-1');

        static::assertSame(0, $e->getCode());
        static::assertSame('id-1', $e->queryId);
        static::assertSame(
            'The connection to ClickHouse at http://localhost:8123 was cut after 499000 rows: curl error 18 ('
            . (string) curl_strerror(18)
            . '). The result is not complete. Check that the server runs, then read again. If the reader paused for more than 30 seconds, the server closed the connection (http_send_timeout of the server): read smaller parts, or raise the setting on the server. Query: SELECT 1',
            $e->getMessage(),
        );
    }

    public function test_cut_before_the_first_row_does_not_speak_about_the_reader(): void
    {
        static::assertStringNotContainsString(
            'reader paused',
            QueryException::cut('http://localhost:8123', 0, 18, 'SELECT 1', null)->getMessage(),
        );
    }

    public function test_cut_without_a_curl_error(): void
    {
        static::assertStringContainsString(
            'was cut after 2 rows: the last line has no end. The result is not complete.',
            QueryException::cut('http://localhost:8123', 2, 0, 'SELECT 1', null)->getMessage(),
        );
    }

    public function test_without_length(): void
    {
        static::assertSame(
            'The response of ClickHouse at http://localhost:8123 has no length and no chunks, so a cut could not be noticed. Check the proxy between Flow and ClickHouse: it must use HTTP/1.1. Query: SELECT 1',
            QueryException::withoutLength('http://localhost:8123', 'SELECT 1', null)->getMessage(),
        );
    }

    public function test_duplicate_column(): void
    {
        $e = QueryException::duplicateColumn('id', 'SELECT 1 AS id, 2 AS id', 'id-1');

        static::assertSame(0, $e->getCode());
        static::assertSame('id-1', $e->queryId);
        static::assertSame(
            'The query returns two columns named "id". Give each column its own name with AS. Query: SELECT 1 AS id, 2 AS id',
            $e->getMessage(),
        );
    }

    public function test_own_format(): void
    {
        $e = QueryException::ownFormat('CSV', 'id-1');

        static::assertSame('id-1', $e->queryId);
        static::assertSame(
            'The query sets its own output format (CSV). Remove the FORMAT clause from the query.',
            $e->getMessage(),
        );
    }

    public function test_row_is_not_json(): void
    {
        $previous = new JsonException('Syntax error');
        $e = QueryException::rowIsNotJson(3, 'SELECT 1', 'id-1', $previous);

        static::assertSame(
            'Row 3 of the result is not valid JSON. Check the proxy between Flow and ClickHouse: it must pass the response unchanged. Query: SELECT 1',
            $e->getMessage(),
        );
        static::assertSame('id-1', $e->queryId);
        static::assertSame($previous, $e->getPrevious());
    }

    public function test_row_is_not_utf8(): void
    {
        $previous = new JsonException('Malformed UTF-8 characters');
        $e = QueryException::rowIsNotUtf8(3, 'SELECT 1', 'id-1', $previous);

        static::assertSame(
            'Row 3 has a String that is not UTF-8. Select it as hex(<column>). Query: SELECT 1',
            $e->getMessage(),
        );
        static::assertSame('id-1', $e->queryId);
        static::assertSame($previous, $e->getPrevious());
    }

    public function test_parameter_too_large(): void
    {
        $e = QueryException::parameterTooLarge('note', 200_000, 131_072);

        static::assertNull($e->queryId);
        static::assertSame(
            'Parameter "note" needs 200000 bytes in the URL, and ClickHouse limits one parameter there to 131072 bytes. Write large values with insert().',
            $e->getMessage(),
        );
    }

    public function test_parameters_too_large(): void
    {
        $e = QueryException::parametersTooLarge(1_200_000, 5_000, 1_048_576);

        static::assertNull($e->queryId);
        static::assertSame(
            'The 5000 parameters of the query need 1200000 bytes, and ClickHouse limits all parameters of one query to about 1048576 bytes. Send fewer values in one query, or write them with insert() into a table and join it.',
            $e->getMessage(),
        );
    }

    public function test_column_name_is_not_utf8(): void
    {
        $previous = new JsonException('Malformed UTF-8 characters', 5);
        $e = QueryException::columnNameIsNotUtf8('SELECT 1', 'id-1', $previous);

        static::assertSame(0, $e->getCode());
        static::assertSame('id-1', $e->queryId);
        static::assertSame($previous, $e->getPrevious());
        static::assertSame(
            'The result has a column name that is not UTF-8. Give the column a name with AS. Query: SELECT 1',
            $e->getMessage(),
        );
    }

    public function test_header_is_not_json(): void
    {
        $previous = new JsonException('Syntax error', 4);
        $e = QueryException::headerIsNotJson('http://localhost:8123', 'SELECT 1', 'id-1', $previous);

        static::assertSame(0, $e->getCode());
        static::assertSame('id-1', $e->queryId);
        static::assertSame($previous, $e->getPrevious());
        static::assertSame(
            'The response of ClickHouse at http://localhost:8123 does not start with the column names and types. Check the proxy between Flow and ClickHouse: it must pass the response unchanged. Query: SELECT 1',
            $e->getMessage(),
        );
    }

    public function test_query_preview(): void
    {
        static::assertSame('SELECT 1', QueryException::queryPreview('SELECT 1'));
        static::assertSame(str_repeat('x', 1_000), QueryException::queryPreview(str_repeat('x', 1_000)));
        static::assertSame(str_repeat('x', 1_000) . ' ...', QueryException::queryPreview(str_repeat('x', 1_001)));
        static::assertSame(str_repeat('x', 999) . ' ...', QueryException::queryPreview(str_repeat('x', 999) . 'łx'));
        static::assertSame(str_repeat('x', 999) . ' ...', QueryException::queryPreview(str_repeat('x', 999) . '🐘'));
        static::assertSame(
            'x' . str_repeat('ł', 499) . ' ...',
            QueryException::queryPreview('x' . str_repeat('ł', 600)),
        );
        static::assertSame(str_repeat('ł', 500) . ' ...', QueryException::queryPreview(str_repeat('ł', 600)));
    }
}
