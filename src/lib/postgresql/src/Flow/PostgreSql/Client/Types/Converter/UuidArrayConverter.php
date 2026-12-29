<?php

declare(strict_types=1);

namespace Flow\PostgreSql\Client\Types\Converter;

use Flow\PostgreSql\Client\Exception\ValueConversionException;
use Flow\PostgreSql\Client\Types\ValueConverter;
use Flow\PostgreSql\Client\Types\ValueType;

use function array_map;
use function implode;
use function is_array;
use function is_string;

final class UuidArrayConverter implements ValueConverter
{
    public function supportedTypeNames(): array
    {
        return [ValueType::UUID_ARRAY->typeName()];
    }

    public function toDatabase(mixed $value): ?string
    {
        if ($value === null) {
            return null;
        }

        if (!is_array($value)) {
            return '{}';
        }

        return '{' . implode(',', array_map(self::encodeElement(...), $value)) . '}';
    }

    private static function encodeElement(mixed $element): string
    {
        if ($element === null) {
            return 'NULL';
        }

        if (is_string($element)) {
            return $element;
        }

        throw ValueConversionException::cannotConvert($element, 'UUID array element');
    }
}
