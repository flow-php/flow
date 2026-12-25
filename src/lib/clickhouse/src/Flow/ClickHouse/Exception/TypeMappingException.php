<?php

declare(strict_types=1);

namespace Flow\ClickHouse\Exception;

use Flow\ClickHouse\Sql\Identifier;
use Flow\Types\Type;
use Flow\Types\Type\Logical\ListType;
use Flow\Types\Type\Logical\MapType;
use Flow\Types\Type\Logical\OptionalType;
use Flow\Types\Type\Logical\StructureType;
use Flow\Types\Type\Native\StringType;
use RuntimeException;
use Throwable;

use function is_array;
use function is_int;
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

    /**
     * @param array<array-key, Type<mixed>> $types by column name
     * @param array<array-key, mixed> $row
     *
     * @return null|self null when no text key of a map became an integer
     */
    public static function forIntegerMapKey(array $types, array $row): ?self
    {
        foreach ($types as $column => $type) {
            $key = self::integerMapKey($type, $row[$column] ?? null);

            if ($key !== null) {
                $name = Identifier::name((string) $column);

                return new self(sprintf(
                    'Column "%s" is a Map with text keys, and PHP turned the key "%d" into an integer, which map<string, ...> of Flow does not accept. Change the keys in the query, for example mapApply((k, v) -> (concat(\'k_\', k), v), %s), or read the column as text with toJSONString(%s).',
                    $column,
                    $key,
                    $name,
                    $name,
                ));
            }
        }

        return null;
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

    /**
     * @param Type<mixed> $type
     */
    private static function integerMapKey(Type $type, mixed $value): ?int
    {
        if ($type instanceof OptionalType) {
            return self::integerMapKey($type->base(), $value);
        }

        if (!is_array($value)) {
            return null;
        }

        $elements = [];

        if ($type instanceof StructureType) {
            foreach ($type->elements() as $element) {
                $elements[$element->name] = $element->type;
            }
        }

        // @mago-expect analysis:mixed-assignment
        foreach ($value as $key => $item) {
            if ($type instanceof MapType && $type->key() instanceof StringType && is_int($key)) {
                return $key;
            }

            $itemType = match (true) {
                $type instanceof MapType => $type->value(),
                $type instanceof ListType => $type->element(),
                default => $elements[$key] ?? null,
            };
            $found = $itemType === null ? null : self::integerMapKey($itemType, $item);

            if ($found !== null) {
                return $found;
            }
        }

        return null;
    }
}
