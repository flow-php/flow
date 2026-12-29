<?php

declare(strict_types=1);

namespace Flow\ETL\Adapter\PostgreSql\Tests\Fixtures\Converter;

use Flow\PostgreSql\Client\Types\ValueConverter;
use Flow\Types\Type;

use function Flow\Types\DSL\type_float;
use function number_format;
use function preg_replace;

final class MoneyAsFloatConverter implements ValueConverter
{
    /**
     * @return Type<float>
     */
    public function flowType(): Type
    {
        return type_float();
    }

    public function fromDatabase(string $value): float
    {
        return (float) preg_replace('/[^0-9.-]/', '', $value);
    }

    public function supportedTypeNames(): array
    {
        return ['money'];
    }

    public function toDatabase(mixed $value): ?string
    {
        return $value === null ? null : number_format($this->flowType()->assert($value), 2, '.', '');
    }

    public function keepsText(): bool
    {
        return false;
    }
}
