<?php

declare(strict_types=1);

namespace Flow\PostgreSql\Client\Exception;

use function mb_strlen;
use function mb_substr;
use function sprintf;

final class ConnectionException extends ClientException
{
    private const int SQL_PREVIEW_LENGTH = 100;

    public static function connectionFailed(string $error): self
    {
        return new self(sprintf('Failed to connect to PostgreSQL: %s', $error));
    }

    public static function extensionNotLoaded(string $extension): self
    {
        return new self(sprintf('PHP extension "%s" is not loaded', $extension));
    }

    public static function notConnected(): self
    {
        return new self('Not connected to PostgreSQL server');
    }

    public static function notificationWaitFailed(string $error): self
    {
        return new self(sprintf('Failed to wait for PostgreSQL notification: %s', $error));
    }

    public static function streamingUnavailable(): self
    {
        return new self(
            'Client::stream() needs pg_set_chunked_rows_size() from ext-pgsql built against libpq 17 or later, and this PHP does not have it. Use Client::cursor() or from_pgsql_cursor() instead.',
        );
    }

    public static function streamOpen(string $sql): self
    {
        return new self(sprintf(
            'Another query is still streaming rows on this client: "%s". Iterate the stream to its end, stop the loop and release the variable that holds it, or use a second client.',
            mb_strlen($sql) > self::SQL_PREVIEW_LENGTH ? mb_substr($sql, 0, self::SQL_PREVIEW_LENGTH) . '...' : $sql,
        ));
    }
}
