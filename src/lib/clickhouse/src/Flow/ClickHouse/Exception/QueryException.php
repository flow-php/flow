<?php

declare(strict_types=1);

namespace Flow\ClickHouse\Exception;

use JsonException;
use RuntimeException;
use Throwable;

use function count;
use function curl_strerror;
use function implode;
use function preg_match;
use function preg_replace;
use function rtrim;
use function sprintf;
use function str_replace;
use function str_starts_with;
use function strlen;
use function substr;

use const CURLE_OPERATION_TIMEDOUT;

final class QueryException extends RuntimeException
{
    private const int BODY_PREVIEW_LENGTH = 200;

    private const int QUERY_LENGTH = 1_000;

    private const string NO_ROW_SENT = ' before it sent a row.';

    public const int SERVER_MESSAGE_LENGTH = 2_000;

    private function __construct(
        string $message,
        ?string $query,
        public readonly ?string $queryId,
        int $code = 0,
        ?Throwable $previous = null,
        public readonly ?string $serverMessage = null,
    ) {
        parent::__construct(
            $query === null ? $message : $message . ' Query: ' . self::queryPreview($query),
            $code,
            $previous,
        );
    }

    public static function cannotConnect(string $url, int $curlCode, string $query): self
    {
        return new self(
            sprintf(
                'Cannot connect to ClickHouse at %s: %s. Check the URL and use the HTTP port (8123 by default), not the native port.',
                $url,
                self::curlError($curlCode),
            ),
            $query,
            null,
        );
    }

    public static function cannotConnectToNativePort(string $address, string $extensionMessage, string $query): self
    {
        return new self(
            sprintf(
                'Cannot connect to ClickHouse at %s: %s. Check the host and use the native port (9000 by default), not the HTTP port.',
                $address,
                rtrim($extensionMessage, '.'),
            ),
            $query,
            null,
        );
    }

    public static function columnNameIsNotUtf8(string $query, ?string $queryId, JsonException $previous): self
    {
        return new self(
            'The result has a column name that is not UTF-8. Give the column a name with AS.',
            $query,
            $queryId,
            previous: $previous,
        );
    }

    public static function connectTimedOut(string $url, int $connectTimeoutMs, string $query): self
    {
        return new self(
            sprintf(
                'Cannot connect to ClickHouse at %s within %d ms: %s. Check the URL, or raise the limit with clickhouse_curl_options()->withConnectTimeout().',
                $url,
                $connectTimeoutMs,
                self::curlError(CURLE_OPERATION_TIMEDOUT),
            ),
            $query,
            null,
        );
    }

    public static function cut(string $url, int $rows, int $curlCode, string $query, ?string $queryId): self
    {
        return new self(
            sprintf(
                'The connection to ClickHouse at %s was cut after %d rows: %s. The result is not complete. Check that the server runs, then read again.%s',
                $url,
                $rows,
                $curlCode === 0 ? 'the last line has no end' : self::curlError($curlCode),
                $rows > 0
                    ? ' If the reader paused for more than 30 seconds, the server closed the connection (http_send_timeout of the server): read smaller parts, or raise the setting on the server.'
                    : '',
            ),
            $query,
            $queryId,
        );
    }

    public static function cutByExtension(string $extensionMessage, int $rows, string $query, ?string $queryId): self
    {
        return new self(
            sprintf(
                'The clickhouse extension stopped the query after %d rows: %s. The result is not complete. Check that the server runs, then read again.',
                $rows,
                rtrim($extensionMessage, '.'),
            ),
            $query,
            $queryId,
        );
    }

    public static function duplicateColumn(string $column, string $query, ?string $queryId): self
    {
        return new self(
            sprintf('The query returns two columns named "%s". Give each column its own name with AS.', $column),
            $query,
            $queryId,
        );
    }

    public static function headerIsNotJson(string $url, string $query, ?string $queryId, JsonException $previous): self
    {
        return new self(
            sprintf(
                'The response of ClickHouse at %s does not start with the column names and types. Check the proxy between Flow and ClickHouse: it must pass the response unchanged.',
                $url,
            ),
            $query,
            $queryId,
            previous: $previous,
        );
    }

    public static function moreThanOneStatement(string $query): self
    {
        return new self(
            'The statement has text after ";". ClickHouse runs one statement per request, and after INSERT ... VALUES it drops the rest without an error. Send each statement on its own. Send rows with insert().',
            $query,
            null,
        );
    }

    public static function ownFormat(string $format, ?string $queryId): self
    {
        return new self(
            sprintf('The query sets its own output format (%s). Remove the FORMAT clause from the query.', $format),
            null,
            $queryId,
        );
    }

    public static function parameterTooLarge(string $name, int $bytes, int $limit): self
    {
        return new self(
            sprintf(
                'Parameter "%s" needs %d bytes in the URL, and ClickHouse limits one parameter there to %d bytes. Write large values with insert().',
                $name,
                $bytes,
                $limit,
            ),
            null,
            null,
        );
    }

    public static function parametersTooLarge(int $bytes, int $parameters, int $limit): self
    {
        return new self(
            sprintf(
                'The %d parameters of the query need %d bytes, and ClickHouse limits all parameters of one query to about %d bytes. Send fewer values in one query, or write them with insert() into a table and join it.',
                $parameters,
                $bytes,
                $limit,
            ),
            null,
            null,
        );
    }

    public static function queryPreview(string $sql): string
    {
        return self::shorten($sql, self::QUERY_LENGTH);
    }

    public static function refused(int $status, string $body, string $query, ?string $queryId): self
    {
        [$code, $serverMessage] = self::serverError($body);

        return new self(sprintf('ClickHouse refused the query (code %d): %s', $code, match (true) {
            $code !== 0 => self::sentence($serverMessage, self::SERVER_MESSAGE_LENGTH),
            $body === '' => sprintf('HTTP status %d.', $status),
            default => sprintf('HTTP status %d: %s', $status, self::sentence($body, self::BODY_PREVIEW_LENGTH)),
        }), $query, $queryId, $code, serverMessage: $code === 0 ? null : $serverMessage);
    }

    public static function stoppedByExtension(string $extensionMessage, string $query, ?string $queryId): self
    {
        return new self(
            sprintf('The clickhouse extension stopped the query: %s.', rtrim($extensionMessage, '.')),
            $query,
            $queryId,
        );
    }

    public static function refusedByServer(int $code, string $serverMessage, string $query, ?string $queryId): self
    {
        $serverMessage = str_starts_with($serverMessage, 'DB::Exception: ')
            ? substr($serverMessage, 15)
            : $serverMessage;

        return new self(
            sprintf(
                'ClickHouse refused the query (code %d): %s',
                $code,
                self::sentence($serverMessage, self::SERVER_MESSAGE_LENGTH),
            ),
            $query,
            $queryId,
            $code,
            serverMessage: $serverMessage,
        );
    }

    /**
     * @param list<string> $columns
     */
    public static function refusedValue(
        array $columns,
        string $extensionMessage,
        ?string $query,
        ?string $queryId,
    ): self {
        return new self(
            sprintf(
                '%s "%s": %s. The clickhouse extension refused the value' . self::NO_ROW_SENT,
                count($columns) === 1 ? 'Column' : 'One of the columns',
                implode('", "', $columns),
                rtrim($extensionMessage, '.'),
            ),
            $query,
            $queryId,
        );
    }

    public static function refusedValueAfter(self $refusal, int $storedRows): self
    {
        return $storedRows === 0
            ? $refusal
            : new self(
                str_replace(
                    self::NO_ROW_SENT,
                    sprintf('. The %d rows of the blocks before it are stored.', $storedRows),
                    $refusal->getMessage(),
                ),
                null,
                $refusal->queryId,
                previous: $refusal,
            );
    }

    public static function rowIsNotJson(int $row, string $query, ?string $queryId, JsonException $previous): self
    {
        return new self(
            sprintf(
                'Row %d of the result is not valid JSON. Check the proxy between Flow and ClickHouse: it must pass the response unchanged.',
                $row,
            ),
            $query,
            $queryId,
            previous: $previous,
        );
    }

    public static function rowIsNotUtf8(int $row, string $query, ?string $queryId, JsonException $previous): self
    {
        return new self(
            sprintf('Row %d has a String that is not UTF-8. Select it as hex(<column>).', $row),
            $query,
            $queryId,
            previous: $previous,
        );
    }

    public static function shorten(string $text, int $length): string
    {
        // the cut can fall inside a UTF-8 character
        return strlen($text) > $length
            ? preg_replace(
                '/(?:[\xC0-\xFF]|[\xE0-\xFF][\x80-\xBF]|[\xF0-\xFF][\x80-\xBF]{2})$/D',
                '',
                substr($text, 0, $length),
            ) . ' ...'
            : $text;
    }

    public static function statementTooLarge(string $table, int $columns, int $bytes, int $limit): self
    {
        return new self(
            sprintf(
                'The INSERT into "%s" with %d columns needs %d bytes, and ClickHouse limits one statement to about %d bytes. Insert fewer columns in one call.',
                $table,
                $columns,
                $bytes,
                $limit,
            ),
            null,
            null,
        );
    }

    public static function stopped(string $serverMessage, int $rows, string $query, ?string $queryId): self
    {
        [$code, $serverMessage] = self::serverError($serverMessage);

        return new self(
            sprintf(
                'ClickHouse stopped the query after %d rows (code %d): %s The rows before the failure are already delivered.',
                $rows,
                $code,
                self::sentence($serverMessage, self::SERVER_MESSAGE_LENGTH),
            ),
            $query,
            $queryId,
            $code,
            serverMessage: $serverMessage,
        );
    }

    public static function timedOut(string $url, int $timeoutMs, string $query, ?string $queryId): self
    {
        return new self(
            sprintf(
                'ClickHouse at %s did not finish within %d ms: %s. Raise the limit with clickhouse_curl_options()->withTimeout(), or make the query faster.',
                $url,
                $timeoutMs,
                self::curlError(CURLE_OPERATION_TIMEDOUT),
            ),
            $query,
            $queryId,
        );
    }

    public static function withoutLength(string $url, string $query, ?string $queryId): self
    {
        return new self(
            sprintf(
                'The response of ClickHouse at %s has no length and no chunks, so a cut could not be noticed. Check the proxy between Flow and ClickHouse: it must use HTTP/1.1.',
                $url,
            ),
            $query,
            $queryId,
        );
    }

    private static function curlError(int $curlCode): string
    {
        return sprintf('curl error %d (%s)', $curlCode, (string) curl_strerror($curlCode));
    }

    private static function sentence(string $text, int $length): string
    {
        $text = rtrim($text, ". \r\n");

        return strlen($text) > $length ? self::shorten($text, $length) : $text . '.';
    }

    /**
     * @return array{int, string}
     */
    private static function serverError(string $text): array
    {
        $matches = [];

        return (
            preg_match('/^Code: (\d+)\. (?:DB::Exception: )?(.*)/s', $text, $matches) === 1
                ? [(int) $matches[1], rtrim($matches[2], "\r\n")]
                : [0, rtrim($text, "\r\n")]
        );
    }
}
