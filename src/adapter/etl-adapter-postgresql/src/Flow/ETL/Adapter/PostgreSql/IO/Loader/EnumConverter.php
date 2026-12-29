<?php

declare(strict_types=1);

namespace Flow\ETL\Adapter\PostgreSql\IO\Loader;

use BackedEnum;
use Flow\PostgreSql\Client\Types\ValueConverter;
use Flow\PostgreSql\Client\Types\ValueType;
use UnitEnum;

final readonly class EnumConverter implements ValueConverter
{
    public function __construct(
        private ValueConverter $next = new HTMLConverter(),
    ) {}

    public function supportedTypeNames(): array
    {
        return [ValueType::TEXT->typeName()];
    }

    public function toDatabase(mixed $value): ?string
    {
        if ($value === null) {
            return null;
        }

        if ($value instanceof BackedEnum) {
            return (string) $value->value;
        }

        if ($value instanceof UnitEnum) {
            return $value->name;
        }

        return $this->next->toDatabase($value);
    }
}
