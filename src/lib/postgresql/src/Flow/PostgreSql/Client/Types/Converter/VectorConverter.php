<?php

declare(strict_types=1);

namespace Flow\PostgreSql\Client\Types\Converter;

use Flow\PostgreSql\Client\Exception\ValueConversionException;
use Flow\PostgreSql\Client\Types\ValueConverter;
use Flow\Types\Type;

use function array_is_list;
use function array_map;
use function explode;
use function Flow\Types\DSL\type_float;
use function Flow\Types\DSL\type_list;
use function implode;
use function is_array;
use function is_finite;
use function is_float;
use function is_int;
use function is_numeric;
use function is_string;
use function str_ends_with;
use function str_starts_with;
use function substr;

final readonly class VectorConverter implements ValueConverter
{
    public function __construct(
        private string $typeName,
    ) {}

    /**
     * @return Type<list<float>>
     */
    public function flowType(): Type
    {
        return type_list(type_float());
    }

    /**
     * @throws ValueConversionException when the text is not a pgvector value
     *
     * @return list<float>
     */
    public function fromDatabase(string $value): array
    {
        if (!str_starts_with($value, '[') || !str_ends_with($value, ']')) {
            throw $this->cannotRead($value);
        }

        $vector = [];

        foreach (explode(',', substr($value, 1, -1)) as $element) {
            $vector[] = is_numeric($element) ? (float) $element : throw $this->cannotRead($value);
        }

        return $vector;
    }

    public function supportedTypeNames(): array
    {
        return [$this->typeName];
    }

    public function toDatabase(mixed $value): ?string
    {
        if ($value === null || is_string($value)) {
            return $value;
        }

        if (!is_array($value) || !array_is_list($value)) {
            throw ValueConversionException::cannotConvert($value, $this->typeName);
        }

        return '[' . implode(',', array_map($this->encodeElement(...), $value)) . ']';
    }

    public function keepsText(): bool
    {
        return false;
    }

    private function cannotRead(string $value): ValueConversionException
    {
        return ValueConversionException::cannotRead($value, $this->typeName, 'a pgvector value');
    }

    private function encodeElement(mixed $element): string
    {
        if (is_int($element) || is_float($element) && is_finite($element)) {
            return (string) $element;
        }

        throw ValueConversionException::cannotConvert($element, $this->typeName . ' element');
    }
}
