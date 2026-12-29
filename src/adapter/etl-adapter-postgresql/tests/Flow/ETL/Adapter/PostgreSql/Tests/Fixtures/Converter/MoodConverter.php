<?php

declare(strict_types=1);

namespace Flow\ETL\Adapter\PostgreSql\Tests\Fixtures\Converter;

use Flow\PostgreSql\Client\Types\ValueConverter;
use Flow\Types\Type;

use function Flow\Types\DSL\type_enum;

final class MoodConverter implements ValueConverter
{
    /**
     * @return Type<Mood>
     */
    public function flowType(): Type
    {
        return type_enum(Mood::class);
    }

    public function fromDatabase(string $value): Mood
    {
        return Mood::from($value);
    }

    public function supportedTypeNames(): array
    {
        return ['mood'];
    }

    public function toDatabase(mixed $value): ?string
    {
        return $value === null ? null : $this->flowType()->assert($value)->value;
    }

    public function keepsText(): bool
    {
        return false;
    }
}
