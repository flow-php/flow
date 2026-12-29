<?php

declare(strict_types=1);

namespace Flow\PostgreSql\Client\Exception;

use function mb_strlen;
use function mb_substr;
use function sprintf;

final class QueryException extends ClientException
{
    private const int SQL_PREVIEW_LENGTH = 100;

    private function __construct(
        string $message,
        private readonly string $sql,
        private readonly PostgreSqlError $error,
    ) {
        parent::__construct($message);
    }

    public static function executionFailed(string $sql, PostgreSqlError $error): self
    {
        return new self(
            sprintf(
                'Query execution failed [%s]: %s%s. SQL: %s',
                $error->sqlState,
                $error->safeMessage(),
                $error->parameterNumber === null ? '' : ' in parameter $' . $error->parameterNumber,
                self::sqlPreview($sql),
            ),
            $sql,
            $error,
        );
    }

    public static function copyNotSupported(string $sql): self
    {
        $message = sprintf(
            'COPY ... TO STDOUT and COPY ... FROM STDIN are not supported by this client: "%s". Use pg_copy_to() or pg_copy_from() instead.',
            self::sqlPreview($sql),
        );

        return new self($message, $sql, PostgreSqlError::unknown($message));
    }

    public static function streamWithoutRows(string $sql): self
    {
        $message = sprintf(
            'Client::stream() needs a statement that returns rows, and "%s" returned no rows. Use execute() for it.',
            self::sqlPreview($sql),
        );

        return new self($message, $sql, PostgreSqlError::unknown($message));
    }

    private static function sqlPreview(string $sql): string
    {
        return mb_strlen($sql) > self::SQL_PREVIEW_LENGTH ? mb_substr($sql, 0, self::SQL_PREVIEW_LENGTH) . '...' : $sql;
    }

    public function error(): PostgreSqlError
    {
        return $this->error;
    }

    public function sql(): string
    {
        return $this->sql;
    }
}
