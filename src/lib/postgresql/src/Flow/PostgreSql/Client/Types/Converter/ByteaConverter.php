<?php

declare(strict_types=1);

namespace Flow\PostgreSql\Client\Types\Converter;

use Flow\PostgreSql\Client\Exception\ValueConversionException;
use Flow\PostgreSql\Client\Types\ValueConverter;
use Flow\PostgreSql\Client\Types\ValueType;

use function bin2hex;
use function is_string;

final class ByteaConverter implements ValueConverter
{
    public function supportedTypeNames(): array
    {
        return [ValueType::BYTEA->typeName()];
    }

    public function toDatabase(mixed $value): ?string
    {
        if ($value === null) {
            return null;
        }

        if (is_string($value)) {
            return '\x' . bin2hex($value);
        }

        throw ValueConversionException::cannotConvert($value, 'bytea');
    }
}
