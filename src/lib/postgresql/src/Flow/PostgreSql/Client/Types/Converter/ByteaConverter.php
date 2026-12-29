<?php

declare(strict_types=1);

namespace Flow\PostgreSql\Client\Types\Converter;

use Flow\PostgreSql\Client\Exception\ValueConversionException;
use Flow\PostgreSql\Client\Types\ValueConverter;
use Flow\PostgreSql\Client\Types\ValueConverters;
use Flow\PostgreSql\Client\Types\ValueType;
use Flow\Types\Type;

use function bin2hex;
use function Flow\Types\DSL\type_string;
use function hex2bin;
use function is_string;
use function str_starts_with;
use function substr;

final readonly class ByteaConverter implements ValueConverter
{
    public function __construct(
        private ValueConverters $converters,
    ) {}

    public function supportedTypeNames(): array
    {
        return [ValueType::BYTEA->typeName()];
    }

    public function toDatabase(mixed $value): ?string
    {
        return is_string($value) ? '\x' . bin2hex($value) : $this->converters->forTypeName('text')->toDatabase($value);
    }

    /**
     * @throws ValueConversionException when the text is not hex output
     */
    public function fromDatabase(string $value): string
    {
        $decoded = str_starts_with($value, '\x') ? hex2bin(substr($value, 2)) : false;

        if ($decoded === false) {
            throw ValueConversionException::invalidByteaData($value);
        }

        return $decoded;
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
        return false;
    }
}
