<?php

declare(strict_types=1);

namespace Flow\ClickHouse\Exception;

use RuntimeException;
use Throwable;

use function sprintf;

final class TypeMappingException extends RuntimeException
{
    public static function brokenType(string $clickHouseType, ?Throwable $previous = null): self
    {
        return new self(
            sprintf('ClickHouse type "%s" is not a complete ClickHouse type.', $clickHouseType),
            previous: $previous,
        );
    }

    public static function column(string $column, self $previous): self
    {
        return new self(sprintf('Column "%s": %s', $column, $previous->getMessage()), previous: $previous);
    }

    public static function fractionTooLong(string $clickHouseType): self
    {
        return new self(sprintf(
            'ClickHouse type "%s" has more than 6 fractional digits, and Flow keeps at most 6.',
            $clickHouseType,
        ));
    }

    public static function mapKey(string $flowType): self
    {
        return new self(sprintf(
            'Flow type "%s" cannot be the key of a map. Flow map keys are strings or integers.',
            $flowType,
        ));
    }

    public static function noClickHouseType(string $flowType): self
    {
        return new self(sprintf(
            'Flow type "%s" has no ClickHouse type. Give the class of the Flow type one in TypesMap: new TypesMap(clickHouseTypes: [<class> => \'String\']).',
            $flowType,
        ));
    }

    public static function noFlowType(string $clickHouseType): self
    {
        return new self(sprintf('ClickHouse type "%s" has no Flow type.', $clickHouseType));
    }

    public static function noPrecision(string $flowType): self
    {
        return new self(sprintf(
            'Flow type "%s" needs a precision in ClickHouse. Give it a type in TypesMap: new TypesMap(clickHouseTypes: [NumericStringType::class => \'Decimal(18, 2)\']), or \'String\'.',
            $flowType,
        ));
    }

    public static function noNullableForm(string $flowType, Throwable $previous): self
    {
        return new self(
            sprintf('Flow type "%s" is nullable. %s', $flowType, $previous->getMessage()),
            previous: $previous,
        );
    }

    public static function offsetZone(string $zone): self
    {
        return new self(sprintf(
            'A datetime of Flow has the offset "%s" as its time zone, and ClickHouse knows only named zones. Use a named zone, for example "Europe/Warsaw" or "UTC".',
            $zone,
        ));
    }

    public static function optionalField(string $flowType, int|string $field): self
    {
        return new self(sprintf(
            'Flow type "%s" has the optional field "%s", and a ClickHouse Tuple has all fields. Make the field a nullable one.',
            $flowType,
            $field,
        ));
    }

    public static function unnamedTupleElement(string $clickHouseType, string $element): self
    {
        return new self(sprintf(
            'ClickHouse type "%s" has the element "%s" without a name, and Flow needs a name for each tuple element.',
            $clickHouseType,
            $element,
        ));
    }

    public static function unknownTimeZone(string $clickHouseType, string $zone, Throwable $previous): self
    {
        return new self(
            sprintf('ClickHouse type "%s" has the time zone "%s", which Flow does not know.', $clickHouseType, $zone),
            previous: $previous,
        );
    }
}
