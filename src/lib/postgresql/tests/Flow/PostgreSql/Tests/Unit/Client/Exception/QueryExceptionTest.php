<?php

declare(strict_types=1);

namespace Flow\PostgreSql\Tests\Unit\Client\Exception;

use Flow\PostgreSql\Client\Exception\PostgreSqlError;
use Flow\PostgreSql\Client\Exception\PostgreSqlErrorCategory;
use Flow\PostgreSql\Client\Exception\QueryException;
use PHPUnit\Framework\TestCase;

use function str_repeat;

final class QueryExceptionTest extends TestCase
{
    public function test_copy_not_supported_message_shows_the_first_100_characters(): void
    {
        static::assertSame(
            'COPY ... TO STDOUT and COPY ... FROM STDIN are not supported by this client: "'
            . str_repeat('c', 100)
            . '...". Use pg_copy_to() or pg_copy_from() instead.',
            QueryException::copyNotSupported(str_repeat('c', 150))->getMessage(),
        );
    }

    public function test_copy_not_supported_reports_an_unknown_error(): void
    {
        $exception = QueryException::copyNotSupported('COPY orders TO STDOUT');

        static::assertSame(PostgreSqlErrorCategory::UNKNOWN, $exception->error()->category);
        static::assertSame($exception->getMessage(), $exception->error()->message);
        static::assertSame('COPY orders TO STDOUT', $exception->sql());
    }

    public function test_stream_without_rows_keeps_the_full_sql(): void
    {
        static::assertSame(str_repeat('b', 150), QueryException::streamWithoutRows(str_repeat('b', 150))->sql());
    }

    public function test_stream_without_rows_message_shows_the_first_100_characters(): void
    {
        static::assertSame(
            'Client::stream() needs a statement that returns rows, and "'
            . str_repeat('b', 100)
            . '..." returned no rows. Use execute() for it.',
            QueryException::streamWithoutRows(str_repeat('b', 150))->getMessage(),
        );
    }

    public function test_stream_without_rows_message_shows_a_short_query_whole(): void
    {
        static::assertSame(
            'Client::stream() needs a statement that returns rows, and "'
            . str_repeat('ż', 100)
            . '" returned no rows. Use execute() for it.',
            QueryException::streamWithoutRows(str_repeat('ż', 100))->getMessage(),
        );
    }

    public function test_stream_without_rows_reports_an_unknown_error(): void
    {
        $exception = QueryException::streamWithoutRows('UPDATE orders SET total = 0');

        static::assertSame(PostgreSqlErrorCategory::UNKNOWN, $exception->error()->category);
        static::assertSame($exception->getMessage(), $exception->error()->message);
    }

    public function test_a_statement_error_shows_the_message_of_the_server(): void
    {
        static::assertSame(
            'Query execution failed [42702]: column reference "id" is ambiguous. SQL: SELECT id FROM orders JOIN items ON items.order_id = orders.id',
            QueryException::executionFailed('SELECT id FROM orders JOIN items ON items.order_id = orders.id', PostgreSqlError::fromDiagnostics(
                '42702',
                'column reference "id" is ambiguous',
            ))->getMessage(),
        );
    }

    public function test_a_data_error_keeps_the_text_of_its_class(): void
    {
        static::assertSame(
            'Query execution failed [22P02]: Invalid data format or value. SQL: SELECT $1::int',
            QueryException::executionFailed('SELECT $1::int', PostgreSqlError::fromDiagnostics(
                '22P02',
                'invalid input syntax for type integer: "4111111111111111"',
            ))->getMessage(),
        );
    }

    public function test_an_error_of_a_parameter_names_its_number_and_not_its_value(): void
    {
        static::assertSame(
            'Query execution failed [22P02]: Invalid data format or value in parameter $2. SQL: SELECT $1::text, $2::int',
            QueryException::executionFailed('SELECT $1::text, $2::int', PostgreSqlError::fromDiagnostics(
                '22P02',
                'invalid input syntax for type integer: "4111111111111111"',
                parameterNumber: 2,
            ))->getMessage(),
        );
    }
}
