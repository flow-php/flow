<?php

declare(strict_types=1);

namespace Flow\PostgreSql\Client\Types\Converter;

use Flow\PostgreSql\Client\Exception\ValueConversionException;
use Flow\PostgreSql\Client\Types\ValueCodec;
use Flow\Types\Type;
use Stringable;

use function Flow\Types\DSL\type_string;
use function is_string;

final readonly class TextCodec implements ValueCodec
{
    public function __construct(
        private string $typeName,
    ) {}

    /**
     * @return Type<string>
     */
    public function flowType(): Type
    {
        return type_string();
    }

    public function fromDatabase(string $value): string
    {
        return $value;
    }

    public function supportedTypeNames(): array
    {
        return [$this->typeName];
    }

    public function toDatabase(mixed $value): ?string
    {
        return match (true) {
            $value === null => null,
            is_string($value), $value instanceof Stringable => (string) $value,
            default => throw ValueConversionException::cannotConvert($value, $this->typeName),
        };
    }
}
