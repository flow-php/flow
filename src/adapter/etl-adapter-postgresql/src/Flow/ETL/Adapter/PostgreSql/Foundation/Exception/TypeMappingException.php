<?php

declare(strict_types=1);

namespace Flow\ETL\Adapter\PostgreSql\Foundation\Exception;

use Flow\ETL\Foundation\Exception\RuntimeException;
use Flow\PostgreSql\Client\Exception\QueryException;
use Flow\PostgreSql\Client\Exception\ValueConversionException;

use function get_debug_type;
use function sprintf;

final class TypeMappingException extends RuntimeException
{
    public static function unsupportedColumnType(string $pgTypeName): self
    {
        return new self(sprintf(
            'PostgreSQL type "%s" has no Flow type. Register a ValueConverter for the type "%s" with $client->converters()->register(), and pass $client->converters() to pgsql_table_to_flow_schema().',
            $pgTypeName,
            $pgTypeName,
        ));
    }

    public static function refusedValue(
        string $column,
        string $typeName,
        mixed $value,
        ValueConversionException $previous,
    ): self {
        return new self(
            sprintf(
                'Cannot write column "%1$s" of PostgreSQL type "%2$s": the value is a PHP %3$s. Cast the column to a string in the format of "%2$s" before the loader, or register a converter for "%2$s".',
                $column,
                $typeName,
                get_debug_type($value),
            ),
            previous: $previous,
        );
    }

    public static function refusedByPostgreSql(
        string $column,
        string $typeName,
        int $row,
        mixed $value,
        QueryException $previous,
    ): self {
        return new self(
            sprintf(
                'Cannot write column "%1$s" of PostgreSQL type "%2$s": PostgreSQL refused the value of row %3$d of the batch [%4$s]. The value is a PHP %5$s. Change the value to the format of "%2$s" before the loader.',
                $column,
                $typeName,
                $row,
                $previous->error()->sqlState,
                get_debug_type($value),
            ),
            previous: $previous,
        );
    }

    public static function unsupportedFlowType(string $flowTypeClass): self
    {
        return new self(sprintf(
            'Flow type "%s" cannot be automatically mapped to a PostgreSQL column type. Provide a column type override to map it explicitly.',
            $flowTypeClass,
        ));
    }
}
