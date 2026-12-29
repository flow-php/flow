<?php

declare(strict_types=1);

namespace Flow\ETL\Adapter\PostgreSql\Tests\Fixtures\Converter;

use Flow\PostgreSql\Client\Types\ValueConverter;
use Flow\Types\Type;

use function array_map;
use function explode;
use function Flow\Types\DSL\type_float;
use function Flow\Types\DSL\type_list;
use function implode;
use function trim;

final class PointConverter implements ValueConverter
{
    /**
     * @return Type<list<float>>
     */
    public function flowType(): Type
    {
        return type_list(type_float());
    }

    /**
     * @return list<float>
     */
    public function fromDatabase(string $value): array
    {
        return array_map(floatval(...), explode(',', trim($value, '()')));
    }

    public function supportedTypeNames(): array
    {
        return ['point'];
    }

    public function toDatabase(mixed $value): ?string
    {
        return $value === null ? null : '(' . implode(',', $this->flowType()->assert($value)) . ')';
    }

    public function keepsText(): bool
    {
        return false;
    }
}
