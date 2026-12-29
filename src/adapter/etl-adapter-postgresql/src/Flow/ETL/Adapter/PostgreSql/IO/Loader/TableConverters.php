<?php

declare(strict_types=1);

namespace Flow\ETL\Adapter\PostgreSql\IO\Loader;

use Flow\ETL\Adapter\PostgreSql\Foundation\Exception\TypeMappingException;
use Flow\PostgreSql\Client\Exception\ValueConversionException;
use Flow\PostgreSql\Client\Types\ValueConverter;
use Flow\PostgreSql\Client\Types\ValueConverters;

use function array_map;

final readonly class TableConverters
{
    /**
     * @var array<string, ValueConverter>
     */
    private array $byColumn;

    private ValueConverter $text;

    /**
     * @param array<string, string> $typeNames column name => type name
     */
    public function __construct(
        private array $typeNames,
        ValueConverters $converters,
    ) {
        $this->byColumn = array_map($converters->forTypeName(...), $typeNames);
        $this->text = $converters->forTypeName('text');
    }

    public function forColumn(string $column): ValueConverter
    {
        return $this->byColumn[$column] ?? $this->text;
    }

    public function typeName(string $column): string
    {
        return $this->typeNames[$column] ?? 'text';
    }

    /**
     * @throws TypeMappingException when the converter of the column refuses the value
     */
    public function toDatabase(string $column, mixed $value): ?string
    {
        if ($value === null) {
            return null;
        }

        try {
            return $this->forColumn($column)->toDatabase($value);
        } catch (ValueConversionException $e) {
            throw $this->refused($column, $value, $e);
        }
    }

    public function refused(string $column, mixed $value, ValueConversionException $previous): TypeMappingException
    {
        return TypeMappingException::refusedValue($column, $this->typeName($column), $value, $previous);
    }
}
