<?php

declare(strict_types=1);

namespace Flow\ETL\Adapter\PostgreSql\Tests\Fixtures\Converter;

use Flow\PostgreSql\Client\Types\TwoWayValueConverter;
use Flow\Types\Type;

use function Flow\Types\DSL\type_string;
use function trim;

final class MarkedTextConverter implements TwoWayValueConverter
{
    /**
     * @return Type<string>
     */
    public function flowType(): Type
    {
        return type_string();
    }

    public function fromDatabase(string $value): string
    {
        return trim($value, '<>');
    }

    public function supportedTypes(): array
    {
        return ['text', 'xml'];
    }

    public function toDatabase(mixed $value): ?string
    {
        return $value === null ? null : '<' . $this->flowType()->assert($value) . '>';
    }
}
