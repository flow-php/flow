<?php

declare(strict_types=1);

namespace Flow\PostgreSql\Client\Types\Converter;

use Flow\PostgreSql\Client\Types\ValueConverter;
use Flow\PostgreSql\Client\Types\ValueType;
use Flow\Types\Type;

use function Flow\Types\DSL\type_integer;

use const PHP_INT_SIZE;

final readonly class Int8Converter implements ValueConverter
{
    public function __construct(
        private IntegerConverter $integer = new IntegerConverter(),
    ) {}

    public function supportedTypeNames(): array
    {
        return [ValueType::INT8->typeName()];
    }

    public function toDatabase(mixed $value): ?string
    {
        return $this->integer->toDatabase($value);
    }

    public function fromDatabase(string $value): int|string
    {
        return PHP_INT_SIZE >= 8 ? (int) $value : $value;
    }

    /**
     * @return Type<int>
     */
    public function flowType(): Type
    {
        return type_integer();
    }

    public function keepsText(): bool
    {
        return PHP_INT_SIZE < 8;
    }
}
