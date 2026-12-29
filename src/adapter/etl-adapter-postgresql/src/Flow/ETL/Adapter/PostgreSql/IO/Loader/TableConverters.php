<?php

declare(strict_types=1);

namespace Flow\ETL\Adapter\PostgreSql\IO\Loader;

use Flow\ETL\Adapter\PostgreSql\Foundation\Exception\TypeMappingException;
use Flow\ETL\Adapter\PostgreSql\Values\Schema\TypesMap;
use Flow\PostgreSql\Client\Types\ValueConverter;
use Flow\PostgreSql\Client\Types\ValueConverters;
use Flow\Types\Type;

final readonly class TableConverters
{
    /**
     * @param array<string, ValueConverter> $byColumn
     */
    public function __construct(
        private array $byColumn,
        private ValueConverters $converters,
        private TypesMap $typesMap,
    ) {}

    /**
     * @param Type<mixed> $type
     *
     * @throws TypeMappingException when the Flow type is not in the map
     */
    public function forColumn(string $column, Type $type): ValueConverter
    {
        return $this->byColumn[$column] ?? $this->converters->forValueType($this->typesMap->valueType($column, $type));
    }

    /**
     * @param Type<mixed> $type
     *
     * @throws TypeMappingException when a value that is not null has a Flow type that is not in the map
     */
    public function toDatabase(string $column, Type $type, mixed $value): ?string
    {
        return $value === null ? null : $this->forColumn($column, $type)->toDatabase($value);
    }
}
