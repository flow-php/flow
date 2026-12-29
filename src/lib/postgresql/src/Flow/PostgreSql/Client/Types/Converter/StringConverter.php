<?php

declare(strict_types=1);

namespace Flow\PostgreSql\Client\Types\Converter;

use BackedEnum;
use DateInterval;
use DateTimeInterface;
use Flow\PostgreSql\Client\Exception\ValueConversionException;
use Flow\PostgreSql\Client\Types\ValueConverter;
use Flow\PostgreSql\Client\Types\ValueConverters;
use Flow\Types\Type;
use Stringable;
use UnitEnum;

use function array_values;
use function Flow\Types\DSL\type_string;
use function is_array;
use function is_bool;
use function is_float;
use function is_int;
use function is_string;

final readonly class StringConverter implements ValueConverter
{
    /**
     * @var list<string>
     */
    private array $typeNames;

    public function __construct(
        private ValueConverters $converters,
        string ...$typeNames,
    ) {
        $this->typeNames = array_values($typeNames);
    }

    public function supportedTypeNames(): array
    {
        return $this->typeNames;
    }

    public function toDatabase(mixed $value): ?string
    {
        if (is_string($value)) {
            return $value;
        }

        return match (true) {
            $value === null => null,
            is_bool($value) => $this->naturalText('bool', $value) ?? (string) $value,
            is_int($value) => $this->naturalText('int8', $value) ?? (string) $value,
            is_float($value) => $this->naturalText('float8', $value) ?? (string) $value,
            $value instanceof DateTimeInterface => $this->naturalText('timestamp', $value) ?? $this->refuse($value),
            $value instanceof DateInterval => $this->naturalText('time', $value) ?? $this->refuse($value),
            is_array($value) => $this->naturalText('jsonb', $value) ?? $this->refuse($value),
            $value instanceof BackedEnum => (string) $value->value,
            $value instanceof UnitEnum => $value->name,
            $value instanceof Stringable => (string) $value,
            default => $this->refuse($value),
        };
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

    private function naturalText(string $typeName, mixed $value): ?string
    {
        $converter = $this->converters->forTypeName($typeName);

        return $converter === $this || $converter === $this->converters->forTypeName('text')
            ? null
            : $converter->toDatabase($value);
    }

    private function refuse(mixed $value): never
    {
        throw ValueConversionException::cannotConvert($value, 'string');
    }
}
