<?php

declare(strict_types=1);

namespace Flow\PostgreSql\Client\Types\Converter;

use Flow\PostgreSql\Client\Exception\ValueConversionException;
use Flow\PostgreSql\Client\Types\ValueConverter;
use Flow\PostgreSql\Client\Types\ValueType;
use Flow\Types\Type;

use function Flow\Types\DSL\type_boolean;
use function is_bool;
use function is_string;

final class BooleanConverter implements ValueConverter
{
    public function supportedTypeNames(): array
    {
        return [ValueType::BOOL->typeName()];
    }

    public function toDatabase(mixed $value): ?string
    {
        if ($value === null) {
            return null;
        }

        if (is_bool($value)) {
            return $value ? 't' : 'f';
        }

        if ($value === 1 || $value === 0) {
            return $value === 1 ? 't' : 'f';
        }

        if (is_string($value)) {
            return $value;
        }

        throw ValueConversionException::cannotConvert($value, 'boolean');
    }

    public function fromDatabase(string $value): bool
    {
        return $value === 't';
    }

    /**
     * @return Type<bool>
     */
    public function flowType(): Type
    {
        return type_boolean();
    }

    public function keepsText(): bool
    {
        return false;
    }
}
