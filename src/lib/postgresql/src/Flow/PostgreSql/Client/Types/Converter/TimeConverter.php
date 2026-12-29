<?php

declare(strict_types=1);

namespace Flow\PostgreSql\Client\Types\Converter;

use DateInterval;
use DateTimeInterface;
use Flow\PostgreSql\Client\Exception\ValueConversionException;
use Flow\PostgreSql\Client\Types\ValueConverter;
use Flow\PostgreSql\Client\Types\ValueType;
use Flow\Types\Type;

use function Flow\Types\DSL\type_time;
use function is_string;
use function sprintf;

final class TimeConverter implements ValueConverter
{
    public function supportedTypeNames(): array
    {
        return [ValueType::TIME->typeName()];
    }

    public function toDatabase(mixed $value): ?string
    {
        if ($value === null) {
            return null;
        }

        if ($value instanceof DateTimeInterface) {
            return $value->format('H:i:s.u');
        }

        if ($value instanceof DateInterval) {
            return sprintf('%02d:%02d:%02d', $value->h, $value->i, $value->s);
        }

        if (is_string($value)) {
            return $value;
        }

        throw ValueConversionException::cannotConvert($value, 'time');
    }

    public function fromDatabase(string $value): string
    {
        return $value;
    }

    /**
     * @return Type<DateInterval>
     */
    public function flowType(): Type
    {
        return type_time();
    }

    public function keepsText(): bool
    {
        return true;
    }
}
