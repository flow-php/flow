<?php

declare(strict_types=1);

namespace Flow\Bridge\Symfony\PostgreSqlBundle\Tests\Fixtures;

use Flow\PostgreSql\Client\Types\TwoWayValueConverter;
use Flow\Types\Type;

use function Flow\Types\DSL\type_string;

final class CitextConverter implements TwoWayValueConverter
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
        return $value;
    }

    public function supportedTypes(): array
    {
        return ['citext'];
    }

    public function toDatabase(mixed $value): ?string
    {
        return $value === null ? null : $this->flowType()->assert($value);
    }
}
