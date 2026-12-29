<?php

declare(strict_types=1);

namespace Flow\PostgreSql\Client\Types\Converter;

use DateTimeInterface;
use Flow\PostgreSql\Client\Exception\ValueConversionException;
use Flow\PostgreSql\Client\Types\ValueConverter;
use Flow\PostgreSql\Client\Types\ValueType;
use Flow\Types\Type;

use function Flow\Types\DSL\type_date;
use function is_string;

final class DateConverter implements ValueConverter
{
    public function supportedTypeNames(): array
    {
        return [ValueType::DATE->typeName()];
    }

    public function toDatabase(mixed $value): ?string
    {
        if ($value === null) {
            return null;
        }

        if ($value instanceof DateTimeInterface) {
            return $value->format('Y-m-d');
        }

        if (is_string($value)) {
            return $value;
        }

        throw ValueConversionException::cannotConvert($value, 'date');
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
        return type_date();
    }

    public function keepsText(): bool
    {
        return true;
    }
}
