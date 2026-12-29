<?php

declare(strict_types=1);

namespace Flow\PostgreSql\Client\Types\Converter;

use Flow\PostgreSql\Client\Exception\ValueConversionException;
use Flow\PostgreSql\Client\Types\ArrayLiteralEscaper;
use Flow\PostgreSql\Client\Types\ArrayLiteralParser;
use Flow\PostgreSql\Client\Types\ValueConverter;
use Flow\Types\Type;

use function array_is_list;
use function array_map;
use function array_values;
use function Flow\Types\DSL\type_list;
use function Flow\Types\DSL\type_optional;
use function implode;
use function is_array;
use function is_string;

final readonly class ArrayConverter implements ValueConverter
{
    private ArrayLiteralParser $parser;

    private bool $elementKeepsText;

    public function __construct(
        private ValueConverter $element,
        private string $elementTypeName,
    ) {
        $this->parser = new ArrayLiteralParser();
        $this->elementKeepsText = $element->keepsText();
    }

    public function supportedTypeNames(): array
    {
        return ['_' . $this->elementTypeName];
    }

    public function toDatabase(mixed $value): ?string
    {
        if ($value === null || is_string($value)) {
            return $value;
        }

        if (!is_array($value) || !array_is_list($value)) {
            throw ValueConversionException::cannotConvert($value, '_' . $this->elementTypeName);
        }

        return '{' . implode(',', array_map($this->encodeElement(...), $value)) . '}';
    }

    /**
     * @throws ValueConversionException when the text is not an array literal
     *
     * @return list<mixed>
     */
    public function fromDatabase(string $value): array
    {
        return $this->decodeElements($this->parser->parse($value));
    }

    /**
     * @return Type<list<mixed>>
     */
    public function flowType(): Type
    {
        return type_list(type_optional($this->element->flowType()));
    }

    public function keepsText(): bool
    {
        return false;
    }

    /**
     * @param array<array-key, mixed> $elements
     *
     * @return list<mixed>
     */
    private function decodeElements(array $elements): array
    {
        return array_map(fn(mixed $element): mixed => match (true) {
            $element === null => null,
            is_array($element) => $this->decodeElements($element),
            $this->elementKeepsText => (string) $element,
            default => $this->element->fromDatabase((string) $element),
        }, array_values($elements));
    }

    private function encodeElement(mixed $element): string
    {
        $text = $this->element->toDatabase($element);

        return $text === null ? 'NULL' : ArrayLiteralEscaper::escape($text);
    }
}
