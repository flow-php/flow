<?php

declare(strict_types=1);

namespace Flow\ETL\Adapter\PostgreSql\Tests\Unit\Foundation\Exception;

use Flow\ETL\Adapter\PostgreSql\Foundation\Exception\TypeMappingException;
use Flow\PostgreSql\Client\Exception\PostgreSqlError;
use Flow\PostgreSql\Client\Exception\QueryException;
use PHPUnit\Framework\TestCase;

final class TypeMappingExceptionTest extends TestCase
{
    public function test_a_value_refused_by_postgresql_is_named_by_its_place_and_its_php_type(): void
    {
        $previous = QueryException::executionFailed('INSERT', PostgreSqlError::fromDiagnostics(
            '22P02',
            'invalid input syntax for type inet: "secret"',
            parameterNumber: 6,
        ));
        $exception = TypeMappingException::refusedByPostgreSql('address', 'inet', 3, 'secret', $previous);

        static::assertSame(
            'Cannot write column "address" of PostgreSQL type "inet": PostgreSQL refused the value of row 3 of the batch [22P02]. The value is a PHP string. Change the value to the format of "inet" before the loader.',
            $exception->getMessage(),
        );
        static::assertSame($previous, $exception->getPrevious());
    }
}
