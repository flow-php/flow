<?php

declare(strict_types=1);

namespace Flow\PostgreSql\Client\Types\Converter;

use Flow\PostgreSql\Client\Exception\ValueConversionException;
use Flow\PostgreSql\Client\Types\ValueConverter;
use Flow\PostgreSql\Client\Types\ValueType;
use Flow\Types\Type;
use Flow\Types\Value\Json;
use Stringable;

use function Flow\Types\DSL\type_json;
use function is_array;
use function is_finite;
use function is_float;
use function is_int;
use function is_string;
use function json_encode;

use const JSON_THROW_ON_ERROR;

final class JsonConverter implements ValueConverter
{
    public function supportedTypeNames(): array
    {
        return [
            ValueType::JSON->typeName(),
            ValueType::JSONB->typeName(),
        ];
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

        if (is_array($value) || is_int($value) || is_float($value) && is_finite($value)) {
            return json_encode($value, JSON_THROW_ON_ERROR);
        }

        throw ValueConversionException::cannotConvert($value, 'json');
    }

    public function fromDatabase(string $value): string
    {
        return $value;
    }

    /**
     * @return Type<Json>
     */
    public function flowType(): Type
    {
        return type_json();
    }

    public function keepsText(): bool
    {
        return true;
    }
}
