<?php

declare(strict_types=1);

namespace Flow\PostgreSql\Client\Types;

use Flow\PostgreSql\Client\Exception\ValueConversionException;
use Flow\PostgreSql\Client\Types\Converter\BoolArrayConverter;
use Flow\PostgreSql\Client\Types\Converter\BooleanConverter;
use Flow\PostgreSql\Client\Types\Converter\ByteaConverter;
use Flow\PostgreSql\Client\Types\Converter\CidrConverter;
use Flow\PostgreSql\Client\Types\Converter\DatabaseTextConverter;
use Flow\PostgreSql\Client\Types\Converter\DateConverter;
use Flow\PostgreSql\Client\Types\Converter\FloatArrayConverter;
use Flow\PostgreSql\Client\Types\Converter\FloatConverter;
use Flow\PostgreSql\Client\Types\Converter\HstoreConverter;
use Flow\PostgreSql\Client\Types\Converter\InetConverter;
use Flow\PostgreSql\Client\Types\Converter\IntArrayConverter;
use Flow\PostgreSql\Client\Types\Converter\IntegerConverter;
use Flow\PostgreSql\Client\Types\Converter\IntervalConverter;
use Flow\PostgreSql\Client\Types\Converter\JsonArrayConverter;
use Flow\PostgreSql\Client\Types\Converter\JsonConverter;
use Flow\PostgreSql\Client\Types\Converter\MoneyConverter;
use Flow\PostgreSql\Client\Types\Converter\MultirangeConverter;
use Flow\PostgreSql\Client\Types\Converter\NumericConverter;
use Flow\PostgreSql\Client\Types\Converter\StringConverter;
use Flow\PostgreSql\Client\Types\Converter\TextArrayConverter;
use Flow\PostgreSql\Client\Types\Converter\TimeConverter;
use Flow\PostgreSql\Client\Types\Converter\TimestampConverter;
use Flow\PostgreSql\Client\Types\Converter\TimestampTzConverter;
use Flow\PostgreSql\Client\Types\Converter\UuidArrayConverter;
use Flow\PostgreSql\Client\Types\Converter\UuidConverter;
use Flow\PostgreSql\Client\Types\Converter\VectorConverter;

use function array_any;
use function array_key_exists;
use function array_keys;
use function str_starts_with;
use function substr;

final class ValueConverters
{
    /** @var array<string, ValueConverter> */
    private array $converters = [];

    /** @var array<string, TwoWayValueConverter> */
    private array $readers = [];

    /**
     * @param list<ValueConverter> $converters
     */
    public function __construct(
        array $converters = [],
        private readonly ValueConverter $fallbackConverter = new StringConverter(),
    ) {
        foreach ($converters as $converter) {
            $this->register($converter);
        }
    }

    /**
     * Create with default converters for a specific PostgreSQL version.
     */
    public static function create(PostgreSqlVersion $version = PostgreSqlVersion::V17): self
    {
        return new self(self::defaultConverters($version));
    }

    public function forValueType(ValueType $type): ValueConverter
    {
        return (
            $this->converters[$type->typeName()]
            ?? ($this->isArrayType($type) ? $this->converters[ValueType::TEXT_ARRAY->typeName()] ?? null : null)
            ?? $this->fallbackConverter
        );
    }

    /**
     * Check if a converter exists for the given PostgreSQL type.
     */
    public function has(ValueType $type): bool
    {
        return array_key_exists($type->typeName(), $this->converters) || $this->isArrayType($type);
    }

    public function reader(string $typeName): ?TwoWayValueConverter
    {
        return $this->readers[$typeName] ?? null;
    }

    /**
     * @return list<string>
     */
    public function readerTypeNames(): array
    {
        return array_keys($this->readers);
    }

    /**
     * @throws ValueConversionException when the converter would never be used for one of its types
     */
    public function register(ValueConverter $converter): void
    {
        $typeNames = $converter->supportedTypes();

        foreach ($typeNames as $typeName) {
            $builtIn = array_any(
                ValueType::cases(),
                static fn(ValueType $type): bool => $type->typeName() === $typeName,
            );

            if (!$builtIn && str_starts_with($typeName, '_')) {
                throw ResultCaster::readsBuiltIn(substr($typeName, 1))
                    ? ValueConversionException::converterForBuiltInTypeArray($typeName)
                    : ValueConversionException::converterForExtensionTypeArray($typeName);
            }

            if ($converter instanceof TwoWayValueConverter && ResultCaster::readsBuiltIn($typeName)) {
                throw ValueConversionException::readerForBuiltInType($typeName);
            }

            if (!$builtIn && !$converter instanceof TwoWayValueConverter) {
                throw ValueConversionException::writeOnlyConverterForExtensionType($typeName);
            }
        }

        foreach ($typeNames as $typeName) {
            $this->converters[$typeName] = $converter;

            if ($converter instanceof TwoWayValueConverter) {
                $this->readers[$typeName] = $converter;
            } else {
                unset($this->readers[$typeName]);
            }
        }
    }

    public function unregister(ValueType|string $type): void
    {
        $typeName = $type instanceof ValueType ? $type->typeName() : $type;

        unset($this->converters[$typeName], $this->readers[$typeName]);
    }

    private function isArrayType(ValueType $type): bool
    {
        return match ($type) {
            ValueType::BOOL_ARRAY,
            ValueType::INT2_ARRAY,
            ValueType::INT4_ARRAY,
            ValueType::INT8_ARRAY,
            ValueType::TEXT_ARRAY,
            ValueType::FLOAT4_ARRAY,
            ValueType::FLOAT8_ARRAY,
            ValueType::VARCHAR_ARRAY,
            ValueType::UUID_ARRAY,
            ValueType::JSON_ARRAY,
            ValueType::JSONB_ARRAY,
                => true,
            default => false,
        };
    }

    /**
     * @return list<ValueConverter>
     */
    private static function defaultConverters(PostgreSqlVersion $version): array
    {
        $converters = [
            new StringConverter(),
            new IntegerConverter(),
            new FloatConverter(),
            new BooleanConverter(),
            new DateConverter(),
            new TimeConverter(),
            new TimestampConverter(),
            new TimestampTzConverter(),
            new UuidConverter(),
            new JsonConverter(),
            new ByteaConverter(),
            new BoolArrayConverter(),
            new IntArrayConverter(),
            new FloatArrayConverter(),
            new TextArrayConverter(),
            new UuidArrayConverter(),
            new JsonArrayConverter(),
            new IntervalConverter(),
            new NumericConverter(),
            new MoneyConverter(),
            new InetConverter(),
            new CidrConverter(),
            new HstoreConverter(),
            new VectorConverter('vector'),
            new VectorConverter('halfvec'),
            new DatabaseTextConverter('citext'),
            new DatabaseTextConverter('ltree'),
            new DatabaseTextConverter('sparsevec'),
            new DatabaseTextConverter('geometry'),
            new DatabaseTextConverter('geography'),
        ];

        if ($version->supportsMultirange()) {
            $converters[] = new MultirangeConverter();
        }

        return $converters;
    }
}
