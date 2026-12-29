<?php

declare(strict_types=1);

namespace Flow\PostgreSql\Client\Types\Converter;

use DateInterval;
use Flow\PostgreSql\Client\Types\ValueConverter;
use Flow\PostgreSql\Client\Types\ValueType;
use Flow\Types\Type;

use function Flow\Types\DSL\type_time;
use function preg_replace;

final readonly class TimeTzConverter implements ValueConverter
{
    public function __construct(
        private TimeConverter $time = new TimeConverter(),
    ) {}

    public function supportedTypeNames(): array
    {
        return [ValueType::TIMETZ->typeName()];
    }

    public function toDatabase(mixed $value): ?string
    {
        return $this->time->toDatabase($value);
    }

    public function fromDatabase(string $value): string
    {
        return preg_replace('/[+-]\d{2}(:\d{2}){0,2}$/', '', $value) ?? $value;
    }

    /**
     * @return Type<DateInterval>
     */
    public function flowType(): Type
    {
        return type_time();
    }

    public function keepsText(): bool
    {
        return false;
    }
}
