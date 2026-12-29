<?php

declare(strict_types=1);

namespace Flow\PostgreSql\Client\Infrastructure\PgSql;

use Flow\PostgreSql\Client\Exception\PostgreSqlError;
use PgSql\Connection;
use PgSql\Result;

use function pg_end_copy;
use function pg_get_result;
use function pg_last_error;
use function pg_put_line;
use function pg_result_error;
use function pg_result_error_field;
use function preg_match;

use const PGSQL_COPY_IN;
use const PGSQL_DIAG_COLUMN_NAME;
use const PGSQL_DIAG_CONSTRAINT_NAME;
use const PGSQL_DIAG_CONTEXT;
use const PGSQL_DIAG_MESSAGE_DETAIL;
use const PGSQL_DIAG_MESSAGE_HINT;
use const PGSQL_DIAG_MESSAGE_PRIMARY;
use const PGSQL_DIAG_SCHEMA_NAME;
use const PGSQL_DIAG_SQLSTATE;
use const PGSQL_DIAG_STATEMENT_POSITION;
use const PGSQL_DIAG_TABLE_NAME;

final readonly class PgSqlResults
{
    public function __construct(
        private Connection $connection,
    ) {}

    public static function parameterNumber(string $context): ?int
    {
        $matches = [];

        // PostgreSQL translates the words of this line, and a colon introduces the values of every other kind of line
        return preg_match(
            '/^(?:[^:："$\n]++|"[^"\n]*")*+(?<![A-Za-z0-9_])\$(\d+)(?: = \'(?:[^\']++|\'\')*+\')?\z/mu',
            $context,
            $matches,
        ) === 1
            ? (int) $matches[1]
            : null;
    }

    public function drain(): void
    {
        while (pg_get_result($this->connection) !== false) {
        }
    }

    public function endCopy(int $status): void
    {
        if ($status === PGSQL_COPY_IN) {
            @pg_put_line($this->connection, "\\.\n");
        }

        @pg_end_copy($this->connection);
        $this->drain();
    }

    public function error(?Result $result): PostgreSqlError
    {
        if ($result !== null) {
            $sqlState = pg_result_error_field($result, PGSQL_DIAG_SQLSTATE);
            $message = pg_result_error_field($result, PGSQL_DIAG_MESSAGE_PRIMARY);
            $detail = pg_result_error_field($result, PGSQL_DIAG_MESSAGE_DETAIL);
            $hint = pg_result_error_field($result, PGSQL_DIAG_MESSAGE_HINT);
            $schema = pg_result_error_field($result, PGSQL_DIAG_SCHEMA_NAME);
            $table = pg_result_error_field($result, PGSQL_DIAG_TABLE_NAME);
            $column = pg_result_error_field($result, PGSQL_DIAG_COLUMN_NAME);
            $constraint = pg_result_error_field($result, PGSQL_DIAG_CONSTRAINT_NAME);
            $position = pg_result_error_field($result, PGSQL_DIAG_STATEMENT_POSITION);
            $context = pg_result_error_field($result, PGSQL_DIAG_CONTEXT);

            if ($sqlState !== false && $sqlState !== null) {
                return PostgreSqlError::fromDiagnostics(
                    $sqlState,
                    $message !== false && $message !== null ? $message : (pg_result_error($result) ?: 'Unknown error'),
                    $detail !== false && $detail !== null ? $detail : null,
                    $hint !== false && $hint !== null ? $hint : null,
                    $schema !== false && $schema !== null ? $schema : null,
                    $table !== false && $table !== null ? $table : null,
                    $column !== false && $column !== null ? $column : null,
                    $constraint !== false && $constraint !== null ? $constraint : null,
                    $position !== false && $position !== null ? (int) $position : null,
                    $context !== false && $context !== null ? self::parameterNumber($context) : null,
                );
            }
        }

        $errorMessage = pg_last_error($this->connection);

        return PostgreSqlError::unknown($errorMessage !== '' ? $errorMessage : 'Unknown error');
    }
}
