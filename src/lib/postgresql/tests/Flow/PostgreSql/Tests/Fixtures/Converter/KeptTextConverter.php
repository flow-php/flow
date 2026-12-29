<?php

declare(strict_types=1);

namespace Flow\PostgreSql\Tests\Fixtures\Converter;

use Flow\PostgreSql\Client\Types\ValueConverter;
use Flow\Types\Type;

use function Flow\Types\DSL\type_optional;
use function Flow\Types\DSL\type_string;

final readonly class KeptTextConverter implements ValueConverter
{
    public function supportedTypeNames(): array
    {
        return ['mood'];
    }

    public function toDatabase(mixed $value): ?string
    {
        return type_optional(type_string())->assert($value);
    }

    public function fromDatabase(string $value): string
    {
        return '<' . $value . '>';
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
}
