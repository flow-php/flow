<?php

declare(strict_types=1);

namespace Flow\PostgreSql\Client\Types\Converter;

use DateTimeInterface;
use Flow\PostgreSql\Client\Exception\ValueConversionException;
use Flow\PostgreSql\Client\Types\ValueConverter;
use Flow\PostgreSql\Client\Types\ValueType;
use Flow\Types\Type;

use function Flow\Types\DSL\type_datetime;
use function is_string;

final class TimestampTzConverter implements ValueConverter
{
    public function supportedTypeNames(): array
    {
        return [ValueType::TIMESTAMPTZ->typeName()];
    }

    public function toDatabase(mixed $value): ?string
    {
        if ($value === null) {
            return null;
        }

        if ($value instanceof DateTimeInterface) {
            return $value->format('Y-m-d H:i:s.uP');
        }

        if (is_string($value)) {
            return $value;
        }

        throw ValueConversionException::cannotConvert($value, 'timestamptz');
    }

    public function fromDatabase(string $value): string
    {
        return $value;
    }

    /**
     * @return Type<DateTimeInterface>
     */
    public function flowType(): Type
    {
        return type_datetime();
    }

    public function keepsText(): bool
    {
        return true;
    }
}
