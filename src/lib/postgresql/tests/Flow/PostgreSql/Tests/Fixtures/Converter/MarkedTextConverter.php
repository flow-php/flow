<?php

declare(strict_types=1);

namespace Flow\PostgreSql\Tests\Fixtures\Converter;

use Flow\PostgreSql\Client\Types\Converter\StringConverter;
use Flow\PostgreSql\Client\Types\ValueConverter;
use Flow\PostgreSql\Client\Types\ValueConverters;
use Flow\Types\Type;

use function Flow\Types\DSL\type_string;
use function is_string;

final readonly class MarkedTextConverter implements ValueConverter
{
    private StringConverter $default;

    public function __construct(ValueConverters $converters)
    {
        $this->default = new StringConverter($converters);
    }

    public function supportedTypeNames(): array
    {
        return ['text'];
    }

    public function toDatabase(mixed $value): ?string
    {
        return is_string($value) ? '<' . $value . '>' : $this->default->toDatabase($value);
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
        return false;
    }
}
