<?php

declare(strict_types=1);

namespace Flow\PostgreSql\Tests\Unit\Client\Types;

use Flow\PostgreSql\Client\Exception\ValueConversionException;
use Flow\PostgreSql\Client\Types\Converter\BooleanConverter;
use Flow\PostgreSql\Client\Types\Converter\DatabaseTextConverter;
use Flow\PostgreSql\Client\Types\Converter\HstoreConverter;
use Flow\PostgreSql\Client\Types\Converter\IntArrayConverter;
use Flow\PostgreSql\Client\Types\Converter\IntegerConverter;
use Flow\PostgreSql\Client\Types\Converter\JsonConverter;
use Flow\PostgreSql\Client\Types\Converter\MoneyConverter;
use Flow\PostgreSql\Client\Types\Converter\StringConverter;
use Flow\PostgreSql\Client\Types\Converter\TextArrayConverter;
use Flow\PostgreSql\Client\Types\Converter\TimestampConverter;
use Flow\PostgreSql\Client\Types\Converter\TimestampTzConverter;
use Flow\PostgreSql\Client\Types\Converter\UuidArrayConverter;
use Flow\PostgreSql\Client\Types\Converter\UuidConverter;
use Flow\PostgreSql\Client\Types\Converter\VectorConverter;
use Flow\PostgreSql\Client\Types\PostgreSqlVersion;
use Flow\PostgreSql\Client\Types\TwoWayValueConverter;
use Flow\PostgreSql\Client\Types\ValueConverter;
use Flow\PostgreSql\Client\Types\ValueConverters;
use Flow\PostgreSql\Client\Types\ValueType;
use Flow\PostgreSql\Tests\Fixtures\Converter\MoodConverter;
use PHPUnit\Framework\Attributes\TestWith;
use PHPUnit\Framework\TestCase;

use function is_string;

final class ValueConvertersTest extends TestCase
{
    public function test_array_type_detection(): void
    {
        $converters = ValueConverters::create();

        static::assertTrue($converters->has(ValueType::INT4_ARRAY));
        static::assertTrue($converters->has(ValueType::TEXT_ARRAY));
        static::assertTrue($converters->has(ValueType::UUID_ARRAY));

        static::assertInstanceOf(IntArrayConverter::class, $converters->forValueType(ValueType::INT4_ARRAY));
        static::assertInstanceOf(TextArrayConverter::class, $converters->forValueType(ValueType::TEXT_ARRAY));
        static::assertInstanceOf(UuidArrayConverter::class, $converters->forValueType(ValueType::UUID_ARRAY));
    }

    public function test_create_returns_default_converters(): void
    {
        $converters = ValueConverters::create();

        static::assertTrue($converters->has(ValueType::TEXT));
        static::assertTrue($converters->has(ValueType::INT4));
        static::assertTrue($converters->has(ValueType::BOOL));
        static::assertTrue($converters->has(ValueType::TIMESTAMP));
        static::assertTrue($converters->has(ValueType::UUID));
        static::assertTrue($converters->has(ValueType::JSON));
    }

    public function test_fallback_to_string_converter(): void
    {
        $converters = ValueConverters::create();

        $converter = $converters->forValueType(ValueType::OID);
        static::assertInstanceOf(StringConverter::class, $converter);
    }

    public function test_for_postgrecolumn_type_returns_correct_converter(): void
    {
        $converters = ValueConverters::create();

        static::assertInstanceOf(StringConverter::class, $converters->forValueType(ValueType::TEXT));
        static::assertInstanceOf(IntegerConverter::class, $converters->forValueType(ValueType::INT4));
        static::assertInstanceOf(BooleanConverter::class, $converters->forValueType(ValueType::BOOL));
        static::assertInstanceOf(TimestampConverter::class, $converters->forValueType(ValueType::TIMESTAMP));
        static::assertInstanceOf(TimestampTzConverter::class, $converters->forValueType(ValueType::TIMESTAMPTZ));
        static::assertInstanceOf(UuidConverter::class, $converters->forValueType(ValueType::UUID));
        static::assertInstanceOf(JsonConverter::class, $converters->forValueType(ValueType::JSON));
    }

    public function test_register_adds_custom_converter(): void
    {
        $converters = ValueConverters::create();

        $customConverter = new class implements ValueConverter {
            public function supportedTypes(): array
            {
                return [ValueType::XML->typeName()];
            }

            public function toDatabase(mixed $value): ?string
            {
                return is_string($value) ? $value : null;
            }
        };

        static::assertFalse($converters->has(ValueType::XML));

        $converters->register($customConverter);

        static::assertTrue($converters->has(ValueType::XML));
        static::assertSame($customConverter, $converters->forValueType(ValueType::XML));
    }

    public function test_a_two_way_converter_is_the_reader_of_its_type(): void
    {
        $converters = new ValueConverters();
        $hstore = new HstoreConverter();
        $converters->register($hstore);
        $converters->register(new VectorConverter('vector'));
        $converters->register(new MoodConverter());

        static::assertSame($hstore, $converters->reader('hstore'));
        static::assertSame(['hstore', 'vector', 'mood'], $converters->readerTypeNames());
    }

    public function test_a_write_only_converter_is_not_a_reader(): void
    {
        $converters = ValueConverters::create();

        static::assertNull($converters->reader('int4'));
        static::assertNull($converters->reader('mood'));
        static::assertNotContains('int4', $converters->readerTypeNames());
    }

    public function test_an_array_type_without_a_converter_uses_the_text_array_converter(): void
    {
        $converters = ValueConverters::create();
        $converters->unregister(ValueType::UUID_ARRAY);

        static::assertInstanceOf(TextArrayConverter::class, $converters->forValueType(ValueType::UUID_ARRAY));
    }

    public function test_the_last_registration_for_a_type_name_wins(): void
    {
        $converters = new ValueConverters();
        $last = new HstoreConverter();
        $converters->register(new HstoreConverter());
        $converters->register($last);

        static::assertSame($last, $converters->reader('hstore'));
        static::assertSame(['hstore'], $converters->readerTypeNames());
    }

    public function test_a_write_only_converter_replaces_the_reader_of_its_type(): void
    {
        $converters = ValueConverters::create();
        $reader = static::createStub(TwoWayValueConverter::class);
        $reader->method('supportedTypes')->willReturn(['money']);
        $converters->register($reader);

        static::assertSame($reader, $converters->reader('money'));
        static::assertSame($reader, $converters->forValueType(ValueType::MONEY));

        $converters->register(new MoneyConverter());

        static::assertNull($converters->reader('money'));
        static::assertInstanceOf(MoneyConverter::class, $converters->forValueType(ValueType::MONEY));
    }

    #[TestWith(['int4'])]
    #[TestWith(['_int4'])]
    public function test_register_refuses_a_reader_for_a_type_that_flow_reads(string $typeName): void
    {
        $reader = static::createStub(TwoWayValueConverter::class);
        $reader->method('supportedTypes')->willReturn([$typeName]);

        $this->expectException(ValueConversionException::class);
        $this->expectExceptionMessageIs(
            "Flow already reads the PostgreSQL type \"{$typeName}\", so a TwoWayValueConverter cannot be registered for it. To change how the type is written, register a ValueConverter for \"{$typeName}\".",
        );

        ValueConverters::create()->register($reader);
    }

    /**
     * @param class-string<ValueConverter> $class
     */
    #[TestWith([TwoWayValueConverter::class])]
    #[TestWith([ValueConverter::class])]
    public function test_register_refuses_a_converter_for_an_array_of_an_extension_type(string $class): void
    {
        $converter = static::createStub($class);
        $converter->method('supportedTypes')->willReturn(['_vector']);

        $this->expectException(ValueConversionException::class);
        $this->expectExceptionMessageIs(
            'Flow takes no converter for the PostgreSQL array type "_vector". Register a TwoWayValueConverter for the element type "vector", and Flow reads its arrays with that converter.',
        );

        ValueConverters::create()->register($converter);
    }

    /**
     * @param class-string<ValueConverter> $class
     */
    #[TestWith([TwoWayValueConverter::class])]
    #[TestWith([ValueConverter::class])]
    public function test_register_refuses_a_converter_for_an_array_that_flow_reads(string $class): void
    {
        $converter = static::createStub($class);
        $converter->method('supportedTypes')->willReturn(['_timestamp']);

        $this->expectException(ValueConversionException::class);
        $this->expectExceptionMessageIs(
            'Flow already reads arrays of the PostgreSQL type "timestamp", so no converter can be registered for "_timestamp".',
        );

        ValueConverters::create()->register($converter);
    }

    public function test_a_refused_converter_is_not_registered_for_any_of_its_types(): void
    {
        $converters = new ValueConverters();
        $reader = static::createStub(TwoWayValueConverter::class);
        $reader->method('supportedTypes')->willReturn(['money', 'int4']);

        try {
            $converters->register($reader);
            static::fail('The converter was accepted.');
        } catch (ValueConversionException) {
            static::assertSame([], $converters->readerTypeNames());
            static::assertFalse($converters->has(ValueType::MONEY));
            static::assertFalse($converters->has(ValueType::INT4));
        }
    }

    public function test_register_accepts_a_write_only_converter_for_a_type_that_flow_reads(): void
    {
        $converters = ValueConverters::create();
        $writer = static::createStub(ValueConverter::class);
        $writer->method('supportedTypes')->willReturn(['int4']);
        $converters->register($writer);

        static::assertSame($writer, $converters->forValueType(ValueType::INT4));
    }

    public function test_register_refuses_a_write_only_converter_for_an_extension_type(): void
    {
        $writer = static::createStub(ValueConverter::class);
        $writer->method('supportedTypes')->willReturn(['hstore']);

        $this->expectException(ValueConversionException::class);
        $this->expectExceptionMessageIs(
            'Flow never uses a write-only ValueConverter for the PostgreSQL type "hstore", because the type is not built in. Implement TwoWayValueConverter for an extension type. For a built-in type, compare the name with pg_type.typname, for example "int4" and not "int".',
        );

        ValueConverters::create()->register($writer);
    }

    public function test_unregister_by_type_name_removes_the_reader(): void
    {
        $converters = new ValueConverters();
        $converters->register(new HstoreConverter());
        $converters->unregister('hstore');

        static::assertNull($converters->reader('hstore'));
        static::assertSame([], $converters->readerTypeNames());
    }

    /**
     * @param class-string<TwoWayValueConverter> $class
     */
    #[TestWith(['hstore', HstoreConverter::class])]
    #[TestWith(['citext', DatabaseTextConverter::class])]
    #[TestWith(['ltree', DatabaseTextConverter::class])]
    #[TestWith(['vector', VectorConverter::class])]
    #[TestWith(['halfvec', VectorConverter::class])]
    #[TestWith(['sparsevec', DatabaseTextConverter::class])]
    #[TestWith(['geometry', DatabaseTextConverter::class])]
    #[TestWith(['geography', DatabaseTextConverter::class])]
    public function test_create_registers_a_reader_for_an_extension_type(string $typeName, string $class): void
    {
        static::assertInstanceOf($class, ValueConverters::create()->reader($typeName));
    }

    public function test_an_empty_registry_has_no_readers(): void
    {
        static::assertSame([], new ValueConverters()->readerTypeNames());
    }

    public function test_unregister_removes_one_type_of_a_default_reader(): void
    {
        $converters = ValueConverters::create();
        $converters->unregister('vector');

        static::assertNull($converters->reader('vector'));
        static::assertInstanceOf(VectorConverter::class, $converters->reader('halfvec'));
    }

    public function test_register_replaces_one_type_of_a_default_reader(): void
    {
        $converters = ValueConverters::create();
        $reader = static::createStub(TwoWayValueConverter::class);
        $reader->method('supportedTypes')->willReturn(['vector']);
        $converters->register($reader);

        static::assertSame($reader, $converters->reader('vector'));
        static::assertInstanceOf(VectorConverter::class, $converters->reader('halfvec'));
    }

    public function test_unregister_removes_converter(): void
    {
        $converters = ValueConverters::create();

        static::assertTrue($converters->has(ValueType::UUID));

        $converters->unregister(ValueType::UUID);

        static::assertFalse($converters->has(ValueType::UUID));
        static::assertInstanceOf(StringConverter::class, $converters->forValueType(ValueType::UUID));
    }

    public function test_version_specific_multirange_support(): void
    {
        $v13Converters = ValueConverters::create(PostgreSqlVersion::V13);
        $v14Converters = ValueConverters::create(PostgreSqlVersion::V14);
        $v17Converters = ValueConverters::create(PostgreSqlVersion::V17);

        static::assertFalse(PostgreSqlVersion::V13->supportsMultirange());
        static::assertTrue(PostgreSqlVersion::V14->supportsMultirange());
        static::assertTrue(PostgreSqlVersion::V17->supportsMultirange());

        static::assertTrue($v13Converters->has(ValueType::TEXT));
        static::assertTrue($v14Converters->has(ValueType::TEXT));
        static::assertTrue($v17Converters->has(ValueType::TEXT));
    }
}
