<?php

declare(strict_types=1);

namespace Flow\PostgreSql\Client\Types\Converter;

use Flow\PostgreSql\Client\Exception\ValueConversionException;
use Flow\PostgreSql\Client\Types\ArrayLiteralEscaper;
use Flow\PostgreSql\Client\Types\ValueConverter;

use function array_map;
use function implode;
use function is_array;

final readonly class ConvertedArrayConverter implements ValueConverter
{
    public function __construct(
        private ValueConverter $element,
        private string $elementTypeName,
    ) {}

    public function supportedTypes(): array
    {
        return ['_' . $this->elementTypeName];
    }

    public function toDatabase(mixed $value): ?string
    {
        if ($value === null) {
            return null;
        }

        if (!is_array($value)) {
            throw ValueConversionException::cannotConvert($value, '_' . $this->elementTypeName);
        }

        return '{' . implode(',', array_map($this->encodeElement(...), $value)) . '}';
    }

    private function encodeElement(mixed $element): string
    {
        $text = $this->element->toDatabase($element);

        return $text === null ? 'NULL' : ArrayLiteralEscaper::escape($text);
    }
}
