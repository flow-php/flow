<?php

declare(strict_types=1);

namespace Flow\ClickHouse\Tests\Integration\Client;

use Flow\ClickHouse\Exception\QueryException;
use Flow\ClickHouse\Tests\Context\ScriptedHttpServerContext;
use PHPUnit\Framework\TestCase;

use function dechex;
use function sprintf;
use function strlen;

final class CutResponseTest extends TestCase
{
    private const string FORMAT = "X-ClickHouse-Format: JSONCompactEachRowWithNamesAndTypes\r\n";

    protected ScriptedHttpServerContext $server;

    protected function setUp(): void
    {
        $this->server = new ScriptedHttpServerContext();
    }

    protected function tearDown(): void
    {
        $this->server->stop();
    }

    public function test_chunks_without_the_last_one(): void
    {
        $body = "[\"id\"]\n[\"UInt8\"]\n[1]\n[2]\n";
        $rows = $this->server
            ->start(sprintf(
                "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n%s\r\n%s\r\n%s\r\n",
                self::FORMAT,
                dechex(strlen($body)),
                $body,
            ))
            ->stream('SELECT id FROM t')
            ->rows;

        static::assertSame(['id' => 1], $rows->current());
        $rows->next();
        static::assertSame(['id' => 2], $rows->current());

        $this->expectException(QueryException::class);
        $this->expectExceptionMessageIsOrContains('was cut after 2 rows: curl error 18');

        $rows->next();
    }

    public function test_length_above_the_body(): void
    {
        $this->expectException(QueryException::class);
        $this->expectExceptionMessageIsOrContains('was cut after 0 rows: curl error 18');

        $this->server
            ->start("HTTP/1.1 200 OK\r\nContent-Length: 100\r\n" . self::FORMAT . "\r\n[\"id\"]\n")
            ->stream('SELECT id FROM t');
    }

    public function test_response_without_length_and_chunks(): void
    {
        $this->expectException(QueryException::class);
        $this->expectExceptionMessageIsOrContains('has no length and no chunks, so a cut could not be noticed.');

        $this->server
            ->start("HTTP/1.0 200 OK\r\n" . self::FORMAT . "\r\n[\"id\"]\n[\"UInt8\"]\n[1]\n")
            ->stream('SELECT id FROM t');
    }

    public function test_row_cut_by_the_end_of_the_connection(): void
    {
        $rows = $this->server
            ->start("HTTP/1.1 200 OK\r\nContent-Length: 100\r\n" . self::FORMAT . "\r\n[\"id\"]\n[\"UInt8\"]\n[1\n")
            ->stream('SELECT id FROM t')
            ->rows;

        $this->expectException(QueryException::class);
        $this->expectExceptionMessageIsOrContains('was cut after 1 rows: curl error 18');

        $rows->current();
    }

    public function test_row_that_is_not_json(): void
    {
        $body = "[\"id\"]\n[\"UInt8\"]\n[1]\n[2\n[3]\n";
        $rows = $this->server
            ->start(sprintf(
                "HTTP/1.1 200 OK\r\nX-ClickHouse-Query-Id: id-1\r\nContent-Length: %d\r\n%s\r\n%s",
                strlen($body),
                self::FORMAT,
                $body,
            ))
            ->stream('SELECT id FROM t')
            ->rows;

        static::assertSame(['id' => 1], $rows->current());

        try {
            $rows->next();
            static::fail('The row was accepted.');
        } catch (QueryException $exception) {
            static::assertStringStartsWith('Row 2 of the result is not valid JSON.', $exception->getMessage());
            static::assertSame('id-1', $exception->queryId);
        }
    }
}
