<?php

declare(strict_types=1);

namespace Flow\PostgreSql\Client\Types\Converter;

use Flow\PostgreSql\Client\Exception\ValueConversionException;
use Flow\PostgreSql\Client\Types\ValueConverter;
use Flow\PostgreSql\Client\Types\ValueType;
use Flow\Types\Type;

use function abs;
use function floor;
use function Flow\Types\DSL\type_integer;
use function is_float;
use function is_int;
use function is_string;
use function number_format;

final class IntegerConverter implements ValueConverter
{
    public function supportedTypeNames(): array
    {
        return [
            ValueType::INT2->typeName(),
            ValueType::INT4->typeName(),
            ValueType::OID->typeName(),
        ];
    }

    public function toDatabase(mixed $value): ?string
    {
        if ($value === null) {
            return null;
        }

        if (is_int($value)) {
            return (string) $value;
        }

        if (is_float($value) && $value === floor($value) && abs($value) < 9.0E+15) {
            return number_format($value, 0, '', '');
        }

        if (is_string($value)) {
            return $value;
        }

        throw ValueConversionException::cannotConvert($value, 'integer');
    }

    public function fromDatabase(string $value): int
    {
        return (int) $value;
    }

    /**
     * @return Type<int>
     */
    public function flowType(): Type
    {
        return type_integer();
    }

    public function keepsText(): bool
    {
        return false;
    }
}
