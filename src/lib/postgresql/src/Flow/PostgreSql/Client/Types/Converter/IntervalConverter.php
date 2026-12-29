<?php

declare(strict_types=1);

namespace Flow\PostgreSql\Client\Types\Converter;

use DateInterval;
use Flow\PostgreSql\Client\Exception\ValueConversionException;
use Flow\PostgreSql\Client\Types\ValueConverter;
use Flow\PostgreSql\Client\Types\ValueType;
use Flow\Types\Type;

use function Flow\Types\DSL\type_string;
use function implode;
use function is_string;
use function sprintf;

final class IntervalConverter implements ValueConverter
{
    public function supportedTypeNames(): array
    {
        return [ValueType::INTERVAL->typeName()];
    }

    public function toDatabase(mixed $value): ?string
    {
        if ($value === null) {
            return null;
        }

        if ($value instanceof DateInterval) {
            return $this->formatInterval($value);
        }

        if (is_string($value)) {
            return $value;
        }

        throw ValueConversionException::cannotConvert($value, 'interval');
    }

    public function fromDatabase(string $value): string
    {
        return $value;
    }

    /**
     * @return Type<string>
     */
    public function flowType(): Type
    {
        return type_string();
    }

    public function keepsText(): bool
    {
        return true;
    }

    private function formatInterval(DateInterval $interval): string
    {
        $parts = [];

        if ($interval->y) {
            $parts[] = $interval->y . ' year' . ($interval->y > 1 ? 's' : '');
        }

        if ($interval->m) {
            $parts[] = $interval->m . ' month' . ($interval->m > 1 ? 's' : '');
        }

        if ($interval->d) {
            $parts[] = $interval->d . ' day' . ($interval->d > 1 ? 's' : '');
        }

        if ($interval->h || $interval->i || $interval->s) {
            $parts[] = sprintf('%02d:%02d:%02d', $interval->h, $interval->i, $interval->s);
        }

        return implode(' ', $parts) ?: '0';
    }
}
