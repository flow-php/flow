<?php

declare(strict_types=1);

namespace Flow\PostgreSql\Client\Types;

use Flow\PostgreSql\Client\Types\Converter\ArrayConverter;
use Flow\PostgreSql\Client\Types\Converter\BooleanConverter;
use Flow\PostgreSql\Client\Types\Converter\ByteaConverter;
use Flow\PostgreSql\Client\Types\Converter\DateConverter;
use Flow\PostgreSql\Client\Types\Converter\FloatConverter;
use Flow\PostgreSql\Client\Types\Converter\HstoreConverter;
use Flow\PostgreSql\Client\Types\Converter\Int8Converter;
use Flow\PostgreSql\Client\Types\Converter\IntegerConverter;
use Flow\PostgreSql\Client\Types\Converter\IntervalConverter;
use Flow\PostgreSql\Client\Types\Converter\JsonConverter;
use Flow\PostgreSql\Client\Types\Converter\NumericConverter;
use Flow\PostgreSql\Client\Types\Converter\StringConverter;
use Flow\PostgreSql\Client\Types\Converter\TimeConverter;
use Flow\PostgreSql\Client\Types\Converter\TimestampConverter;
use Flow\PostgreSql\Client\Types\Converter\TimestampTzConverter;
use Flow\PostgreSql\Client\Types\Converter\TimeTzConverter;
use Flow\PostgreSql\Client\Types\Converter\UuidConverter;
use Flow\PostgreSql\Client\Types\Converter\VectorConverter;
use Flow\PostgreSql\Client\Types\Converter\XmlConverter;

use function array_key_exists;
use function array_keys;
use function str_starts_with;
use function substr;

final class ValueConverters
{
    /** @var array<string, ValueConverter> */
    private array $byTypeName = [];

    private readonly StringConverter $defaultText;

    /**
     * @param list<ValueConverter> $converters
     */
    public function __construct(array $converters = [])
    {
        $this->defaultText = new StringConverter($this);

        foreach ($converters as $converter) {
            $this->register($converter);
        }
    }

    public static function create(): self
    {
        $converters = new self();

        foreach (self::defaultConverters($converters) as $converter) {
            $converters->register($converter);
        }

        return $converters;
    }

    public function forTypeName(string $typeName): ValueConverter
    {
        return (
            $this->byTypeName[$typeName]
            ?? (
                str_starts_with($typeName, '_')
                    ? new ArrayConverter($this->forTypeName(substr($typeName, 1)), substr($typeName, 1))
                    : $this->defaultText
            )
        );
    }

    public function forValueType(ValueType $type): ValueConverter
    {
        return $this->forTypeName($type->typeName());
    }

    public function has(string $typeName): bool
    {
        return (
            array_key_exists($typeName, $this->byTypeName)
            || str_starts_with($typeName, '_') && array_key_exists(substr($typeName, 1), $this->byTypeName)
        );
    }

    /**
     * @return list<string>
     */
    public function typeNames(): array
    {
        return array_keys($this->byTypeName);
    }

    public function register(ValueConverter $converter): void
    {
        foreach ($converter->supportedTypeNames() as $typeName) {
            $this->byTypeName[$typeName] = $converter;
        }
    }

    public function unregister(ValueType|string $type): void
    {
        unset($this->byTypeName[$type instanceof ValueType ? $type->typeName() : $type]);
    }

    /**
     * @return list<ValueConverter>
     */
    private static function defaultConverters(self $converters): array
    {
        return [
            new StringConverter(
                $converters,
                'text',
                'varchar',
                'bpchar',
                'char',
                'citext',
                'ltree',
                'sparsevec',
                'geometry',
                'geography',
                'macaddr',
                'money',
                'inet',
                'cidr',
                'int4range',
                'int8range',
                'numrange',
                'tsrange',
                'tstzrange',
                'daterange',
            ),
            new XmlConverter($converters),
            new IntegerConverter(),
            new Int8Converter(),
            new FloatConverter(),
            new BooleanConverter(),
            new DateConverter(),
            new TimeConverter(),
            new TimeTzConverter(),
            new TimestampConverter(),
            new TimestampTzConverter(),
            new UuidConverter(),
            new JsonConverter(),
            new ByteaConverter($converters),
            new IntervalConverter(),
            new NumericConverter(),
            new HstoreConverter(),
            new VectorConverter('vector'),
            new VectorConverter('halfvec'),
        ];
    }
}
