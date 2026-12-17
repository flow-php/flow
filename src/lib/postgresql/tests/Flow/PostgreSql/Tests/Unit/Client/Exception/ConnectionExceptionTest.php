<?php

declare(strict_types=1);

namespace Flow\PostgreSql\Tests\Unit\Client\Exception;

use Flow\PostgreSql\Client\Exception\ConnectionException;
use PHPUnit\Framework\TestCase;

use function str_repeat;

final class ConnectionExceptionTest extends TestCase
{
    public function test_stream_open_names_the_streaming_query(): void
    {
        static::assertSame(
            'Another query is still streaming rows on this client: "SELECT id FROM orders". Iterate the stream to its end, stop the loop and release the variable that holds it, or use a second client.',
            ConnectionException::streamOpen('SELECT id FROM orders')->getMessage(),
        );
    }

    public function test_stream_open_shows_the_first_100_characters_of_the_query(): void
    {
        static::assertSame(
            'Another query is still streaming rows on this client: "'
            . str_repeat('a', 100)
            . '...". Iterate the stream to its end, stop the loop and release the variable that holds it, or use a second client.',
            ConnectionException::streamOpen(str_repeat('a', 150))->getMessage(),
        );
    }

    public function test_streaming_unavailable_names_the_alternatives(): void
    {
        static::assertSame(
            'Client::stream() needs pg_set_chunked_rows_size() from ext-pgsql built against libpq 17 or later, and this PHP does not have it. Use Client::cursor() or from_pgsql_cursor() instead.',
            ConnectionException::streamingUnavailable()->getMessage(),
        );
    }
}
