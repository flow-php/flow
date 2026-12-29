<?php

declare(strict_types=1);

namespace Flow\PostgreSql\Client\Types\Converter;

use Flow\PostgreSql\Client\Exception\ValueConversionException;
use Flow\PostgreSql\Client\Types\ValueConverter;
use Flow\PostgreSql\Client\Types\ValueType;
use Flow\Types\Type;
use Flow\Types\Value\Uuid;
use Stringable;

use function Flow\Types\DSL\type_uuid;
use function is_string;

final class UuidConverter implements ValueConverter
{
    public function supportedTypeNames(): array
    {
        return [ValueType::UUID->typeName()];
    }

    public function toDatabase(mixed $value): ?string
    {
        if ($value === null) {
            return null;
        }

        if (is_string($value)) {
            return $value;
        }

        if ($value instanceof Stringable) {
            return $value->__toString();
        }

        throw ValueConversionException::cannotConvert($value, 'uuid');
    }

    public function fromDatabase(string $value): string
    {
        return $value;
    }

    /**
     * @return Type<Uuid>
     */
    public function flowType(): Type
    {
        return type_uuid();
    }

    public function keepsText(): bool
    {
        return true;
    }
}
