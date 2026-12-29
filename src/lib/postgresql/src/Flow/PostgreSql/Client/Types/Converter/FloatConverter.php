<?php

declare(strict_types=1);

namespace Flow\PostgreSql\Client\Types\Converter;

use Flow\PostgreSql\Client\Exception\ValueConversionException;
use Flow\PostgreSql\Client\Types\ValueConverter;
use Flow\PostgreSql\Client\Types\ValueType;
use Flow\Types\Type;

use function floatval;
use function Flow\Types\DSL\type_float;
use function is_float;
use function is_infinite;
use function is_int;
use function is_nan;
use function is_string;

use const INF;
use const NAN;

final class FloatConverter implements ValueConverter
{
    public function supportedTypeNames(): array
    {
        return [
            ValueType::FLOAT4->typeName(),
            ValueType::FLOAT8->typeName(),
        ];
    }

    public function toDatabase(mixed $value): ?string
    {
        if ($value === null) {
            return null;
        }

        if (is_float($value)) {
            if (is_nan($value)) {
                return 'NaN';
            }

            if (is_infinite($value)) {
                return $value > 0 ? 'Infinity' : '-Infinity';
            }

            return (string) $value;
        }

        if (is_int($value)) {
            return (string) $value;
        }

        if (is_string($value)) {
            return $value;
        }

        throw ValueConversionException::cannotConvert($value, 'float');
    }

    public function fromDatabase(string $value): float
    {
        return match ($value) {
            'Infinity' => INF,
            '-Infinity' => -INF,
            'NaN' => NAN,
            default => floatval($value),
        };
    }

    /**
     * @return Type<float>
     */
    public function flowType(): Type
    {
        return type_float();
    }

    public function keepsText(): bool
    {
        return false;
    }
}
