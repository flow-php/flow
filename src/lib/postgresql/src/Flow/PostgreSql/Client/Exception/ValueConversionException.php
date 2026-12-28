<?php

declare(strict_types=1);

namespace Flow\PostgreSql\Client\Exception;

use function get_debug_type;
use function sprintf;
use function strlen;
use function substr;

final class ValueConversionException extends ClientException
{
    public static function ambiguousArrayType(): self
    {
        return new self(
            'Array parameters require explicit type specification. Use typed($array, ValueType::INT4_ARRAY) or similar to specify the target array type.',
        );
    }

    public static function cannotConvert(mixed $value, string $targetType): self
    {
        $valueType = get_debug_type($value);

        return new self(sprintf('Cannot convert value of type "%s" to "%s"', $valueType, $targetType));
    }

    public static function cannotRead(string $value, string $typeName, string $readAs): self
    {
        return new self(sprintf(
            'Cannot read "%s" as the PostgreSQL type "%s". Flow reads "%s" as %s. For another type with this name, call $client->converters()->unregister(\'%s\') or register a converter of your own.',
            strlen($value) > 20 ? substr($value, 0, 20) . '...' : $value,
            $typeName,
            $typeName,
            $readAs,
            $typeName,
        ));
    }

    public static function converterForBuiltInTypeArray(string $typeName): self
    {
        return new self(sprintf(
            'Flow already reads arrays of the PostgreSQL type "%s", so no converter can be registered for "%s".',
            substr($typeName, 1),
            $typeName,
        ));
    }

    public static function converterForExtensionTypeArray(string $typeName): self
    {
        return new self(sprintf(
            'Flow takes no converter for the PostgreSQL array type "%s". Register a TwoWayValueConverter for the element type "%s", and Flow reads its arrays with that converter.',
            $typeName,
            substr($typeName, 1),
        ));
    }

    public static function invalidArrayLiteral(string $literal, string $reason): self
    {
        $preview = strlen($literal) > 20 ? substr($literal, 0, 20) . '...' : $literal;

        return new self(sprintf('Invalid PostgreSQL array literal (%s): %s', $reason, $preview));
    }

    public static function invalidByteaData(string $value): self
    {
        $preview = strlen($value) > 20 ? substr($value, 0, 20) . '...' : $value;

        return new self(sprintf('Invalid bytea hex data: %s', $preview));
    }

    public static function readerForBuiltInType(string $typeName): self
    {
        return new self(sprintf(
            'Flow already reads the PostgreSQL type "%s", so a TwoWayValueConverter cannot be registered for it. To change how the type is written, register a ValueConverter for "%s".',
            $typeName,
            $typeName,
        ));
    }

    public static function writeOnlyConverterForExtensionType(string $typeName): self
    {
        return new self(sprintf(
            'Flow never uses a write-only ValueConverter for the PostgreSQL type "%s", because the type is not built in. Implement TwoWayValueConverter for an extension type. For a built-in type, compare the name with pg_type.typname, for example "int4" and not "int".',
            $typeName,
        ));
    }

    public static function unsupportedOid(int $oid): self
    {
        return new self(sprintf('No type converter registered for PostgreSQL OID %d', $oid));
    }
}
