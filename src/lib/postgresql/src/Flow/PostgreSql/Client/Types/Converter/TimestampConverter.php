<?php

declare(strict_types=1);

namespace Flow\PostgreSql\Client\Types\Converter;

use DateTimeImmutable;
use DateTimeInterface;
use DateTimeZone;
use Flow\PostgreSql\Client\Exception\ValueConversionException;
use Flow\PostgreSql\Client\Types\ValueConverter;
use Flow\PostgreSql\Client\Types\ValueType;
use Flow\Types\Type;

use function Flow\Types\DSL\type_datetime;
use function is_string;

/**
 * Normalized to UTC first, since a timestamp column drops the offset.
 */
final class TimestampConverter implements ValueConverter
{
    public function supportedTypeNames(): array
    {
        return [ValueType::TIMESTAMP->typeName()];
    }

    public function toDatabase(mixed $value): ?string
    {
        if ($value === null) {
            return null;
        }

        if ($value instanceof DateTimeInterface) {
            return DateTimeImmutable::createFromInterface($value)
                ->setTimezone(new DateTimeZone('UTC'))
                ->format('Y-m-d H:i:s.u');
        }

        if (is_string($value)) {
            return $value;
        }

        throw ValueConversionException::cannotConvert($value, 'timestamp');
    }

    public function fromDatabase(string $value): string
    {
        if ($value === 'infinity' || $value === '-infinity') {
            return $value;
        }

        return $value . '+00:00';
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
        return false;
    }
}
