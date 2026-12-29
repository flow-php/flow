<?php

declare(strict_types=1);

namespace Flow\PostgreSql\Tests\Unit\Client\Types;

use Flow\PostgreSql\Client\Types\Converter\ArrayConverter;
use Flow\PostgreSql\Client\Types\Converter\BooleanConverter;
use Flow\PostgreSql\Client\Types\Converter\ByteaConverter;
use Flow\PostgreSql\Client\Types\Converter\HstoreConverter;
use Flow\PostgreSql\Client\Types\Converter\Int8Converter;
use Flow\PostgreSql\Client\Types\Converter\IntegerConverter;
use Flow\PostgreSql\Client\Types\Converter\JsonConverter;
use Flow\PostgreSql\Client\Types\Converter\StringConverter;
use Flow\PostgreSql\Client\Types\Converter\TimeConverter;
use Flow\PostgreSql\Client\Types\Converter\TimestampConverter;
use Flow\PostgreSql\Client\Types\Converter\TimestampTzConverter;
use Flow\PostgreSql\Client\Types\Converter\TimeTzConverter;
use Flow\PostgreSql\Client\Types\Converter\UuidConverter;
use Flow\PostgreSql\Client\Types\Converter\VectorConverter;
use Flow\PostgreSql\Client\Types\Converter\XmlConverter;
use Flow\PostgreSql\Client\Types\ValueConverter;
use Flow\PostgreSql\Client\Types\ValueConverters;
use Flow\PostgreSql\Client\Types\ValueType;
use Flow\PostgreSql\Tests\Fixtures\Converter\MarkedTextConverter;
use Flow\PostgreSql\Tests\Fixtures\Converter\Mood;
use Flow\PostgreSql\Tests\Fixtures\Converter\MoodConverter;
use PHPUnit\Framework\Attributes\TestWith;
use PHPUnit\Framework\TestCase;

use function Flow\Types\DSL\type_string;

final class ValueConvertersTest extends TestCase
{
    /**
     * @param class-string<ValueConverter> $class
     */
    #[TestWith(['text', StringConverter::class])]
    #[TestWith(['varchar', StringConverter::class])]
    #[TestWith(['bpchar', StringConverter::class])]
    #[TestWith(['char', StringConverter::class])]
    #[TestWith(['macaddr', StringConverter::class])]
    #[TestWith(['money', StringConverter::class])]
    #[TestWith(['inet', StringConverter::class])]
    #[TestWith(['cidr', StringConverter::class])]
    #[TestWith(['int4range', StringConverter::class])]
    #[TestWith(['int8range', StringConverter::class])]
    #[TestWith(['numrange', StringConverter::class])]
    #[TestWith(['tsrange', StringConverter::class])]
    #[TestWith(['tstzrange', StringConverter::class])]
    #[TestWith(['daterange', StringConverter::class])]
    #[TestWith(['xml', XmlConverter::class])]
    #[TestWith(['int2', IntegerConverter::class])]
    #[TestWith(['int4', IntegerConverter::class])]
    #[TestWith(['oid', IntegerConverter::class])]
    #[TestWith(['int8', Int8Converter::class])]
    #[TestWith(['bool', BooleanConverter::class])]
    #[TestWith(['bytea', ByteaConverter::class])]
    #[TestWith(['time', TimeConverter::class])]
    #[TestWith(['timetz', TimeTzConverter::class])]
    #[TestWith(['timestamp', TimestampConverter::class])]
    #[TestWith(['timestamptz', TimestampTzConverter::class])]
    #[TestWith(['uuid', UuidConverter::class])]
    #[TestWith(['json', JsonConverter::class])]
    public function test_create_registers_a_converter_for_a_built_in_type(string $typeName, string $class): void
    {
        $converters = ValueConverters::create();

        static::assertTrue($converters->has($typeName));
        static::assertInstanceOf($class, $converters->forTypeName($typeName));
    }

    /**
     * @param class-string<ValueConverter> $class
     */
    #[TestWith(['hstore', HstoreConverter::class])]
    #[TestWith(['citext', StringConverter::class])]
    #[TestWith(['ltree', StringConverter::class])]
    #[TestWith(['vector', VectorConverter::class])]
    #[TestWith(['halfvec', VectorConverter::class])]
    #[TestWith(['sparsevec', StringConverter::class])]
    #[TestWith(['geometry', StringConverter::class])]
    #[TestWith(['geography', StringConverter::class])]
    public function test_create_registers_a_converter_for_an_extension_type(string $typeName, string $class): void
    {
        $converters = ValueConverters::create();

        static::assertTrue($converters->has($typeName));
        static::assertInstanceOf($class, $converters->forTypeName($typeName));
    }

    #[TestWith(['money', 5, '5'])]
    #[TestWith(['money', 1.5, '1.5'])]
    #[TestWith(['cidr', 5, '5'])]
    #[TestWith(['inet', 5, '5'])]
    #[TestWith(['_money', [1, 2], '{1,2}'])]
    public function test_money_inet_and_cidr_take_a_value_as_its_text(
        string $typeName,
        mixed $value,
        string $text,
    ): void {
        static::assertSame($text, ValueConverters::create()->forTypeName($typeName)->toDatabase($value));
    }

    public function test_a_converter_is_found_by_its_type_name(): void
    {
        $hstore = new HstoreConverter();
        $converters = new ValueConverters([$hstore, new VectorConverter('vector'), new MoodConverter()]);

        static::assertSame($hstore, $converters->forTypeName('hstore'));
        static::assertSame(['hstore', 'vector', 'mood'], $converters->typeNames());
    }

    public function test_a_value_type_gives_the_converter_of_its_type_name(): void
    {
        $converters = ValueConverters::create();

        static::assertSame($converters->forTypeName('int4'), $converters->forValueType(ValueType::INT4));
        static::assertEquals($converters->forTypeName('_int4'), $converters->forValueType(ValueType::INT4_ARRAY));
    }

    public function test_an_array_type_gets_the_converter_of_its_element_type(): void
    {
        $converters = new ValueConverters([new MoodConverter()]);
        $moods = $converters->forTypeName('_mood');

        static::assertInstanceOf(ArrayConverter::class, $moods);
        static::assertSame([Mood::HAPPY, null], $moods->fromDatabase('{happy,NULL}'));
        static::assertSame('{sad}', $moods->toDatabase([Mood::SAD]));
    }

    public function test_a_converter_that_is_registered_for_an_array_type_wins(): void
    {
        $converters = ValueConverters::create();
        $converter = static::createStub(ValueConverter::class);
        $converter->method('supportedTypeNames')->willReturn(['_int4']);
        $converters->register($converter);

        static::assertSame($converter, $converters->forTypeName('_int4'));
        static::assertInstanceOf(IntegerConverter::class, $converters->forTypeName('int4'));
    }

    #[TestWith(['name'])]
    #[TestWith(['mood'])]
    #[TestWith(['tsvector'])]
    #[TestWith([''])]
    public function test_a_type_without_a_converter_stays_text(string $typeName): void
    {
        $converters = ValueConverters::create();
        $converter = $converters->forTypeName($typeName);

        static::assertFalse($converters->has($typeName));
        static::assertTrue($converter->keepsText());
        static::assertSame('happy', $converter->fromDatabase('happy'));
        static::assertSame('happy', $converter->toDatabase('happy'));
        static::assertEquals(type_string(), $converter->flowType());
    }

    public function test_an_array_of_a_type_without_a_converter_is_a_list_of_texts(): void
    {
        static::assertSame(
            ['"a"=>"1"'],
            new ValueConverters()
                ->forTypeName('_hstore')
                ->fromDatabase('{"\\"a\\"=>\\"1\\""}'),
        );
    }

    public function test_a_replaced_text_converter_serves_only_the_names_it_lists(): void
    {
        $converters = ValueConverters::create();
        $marked = new MarkedTextConverter($converters);
        $converters->register($marked);

        static::assertSame($marked, $converters->forTypeName('text'));
        static::assertSame($marked, $converters->forValueType(ValueType::TEXT));
        static::assertSame(['<a>'], $converters->forTypeName('_text')->fromDatabase('{a}'));

        foreach (['varchar', 'macaddr', 'int4range', 'name', 'mood', ''] as $typeName) {
            static::assertTrue($converters->forTypeName($typeName)->keepsText());
            static::assertSame('happy', $converters->forTypeName($typeName)->fromDatabase('happy'));
            static::assertSame('happy', $converters->forTypeName($typeName)->toDatabase('happy'));
            static::assertEquals(type_string(), $converters->forTypeName($typeName)->flowType());
        }

        static::assertSame(['happy'], $converters->forTypeName('_mood')->fromDatabase('{happy}'));
    }

    public function test_the_last_registration_for_a_type_name_wins(): void
    {
        $converters = new ValueConverters();
        $last = new HstoreConverter();
        $converters->register(new HstoreConverter());
        $converters->register($last);

        static::assertSame($last, $converters->forTypeName('hstore'));
        static::assertSame(['hstore'], $converters->typeNames());
    }

    public function test_register_replaces_the_converter_of_a_built_in_type(): void
    {
        $converters = ValueConverters::create();
        $yesNo = static::createStub(ValueConverter::class);
        $yesNo->method('supportedTypeNames')->willReturn(['bool']);
        $yesNo->method('toDatabase')->willReturnMap([[true, 'yes'], [false, 'no']]);
        $yesNo->method('fromDatabase')->willReturnMap([['t', 'yes'], ['f', 'no']]);
        $converters->register($yesNo);

        static::assertSame($yesNo, $converters->forValueType(ValueType::BOOL));
        static::assertSame(['yes', 'no'], $converters->forTypeName('_bool')->fromDatabase('{t,f}'));
        static::assertSame('{yes,no}', $converters->forTypeName('_bool')->toDatabase([true, false]));
        static::assertSame('yes', $converters->forTypeName('text')->toDatabase(true));
    }

    public function test_register_replaces_one_type_of_a_default_converter(): void
    {
        $converters = ValueConverters::create();
        $converter = static::createStub(ValueConverter::class);
        $converter->method('supportedTypeNames')->willReturn(['int2']);
        $converters->register($converter);

        static::assertSame($converter, $converters->forTypeName('int2'));
        static::assertInstanceOf(IntegerConverter::class, $converters->forTypeName('int4'));
    }

    #[TestWith(['int4', true])]
    #[TestWith(['_int4', true])]
    #[TestWith(['_xml', true])]
    #[TestWith(['_hstore', true])]
    #[TestWith(['mood', false])]
    #[TestWith(['_mood', false])]
    #[TestWith(['macaddr8', false])]
    #[TestWith(['bit', false])]
    #[TestWith(['varbit', false])]
    #[TestWith(['int', false])]
    public function test_has_is_true_for_a_registered_name_and_for_its_array(string $typeName, bool $has): void
    {
        static::assertSame($has, ValueConverters::create()->has($typeName));
    }

    public function test_has_is_true_for_a_registered_array_type(): void
    {
        $converter = static::createStub(ValueConverter::class);
        $converter->method('supportedTypeNames')->willReturn(['_mood']);
        $converters = new ValueConverters([$converter]);

        static::assertTrue($converters->has('_mood'));
        static::assertFalse($converters->has('mood'));
    }

    public function test_an_empty_registry_has_no_type_names(): void
    {
        static::assertSame([], new ValueConverters()->typeNames());
    }

    public function test_unregister_by_type_name_removes_the_converter(): void
    {
        $converters = new ValueConverters([new HstoreConverter()]);
        $converters->unregister('hstore');

        static::assertFalse($converters->has('hstore'));
        static::assertTrue($converters->forTypeName('hstore')->keepsText());
        static::assertSame([], $converters->typeNames());
    }

    public function test_unregister_by_value_type_removes_the_converter(): void
    {
        $converters = ValueConverters::create();
        $converters->unregister(ValueType::UUID);

        static::assertFalse($converters->has('uuid'));
        static::assertInstanceOf(StringConverter::class, $converters->forValueType(ValueType::UUID));
    }

    public function test_unregister_removes_one_type_of_a_default_converter(): void
    {
        $converters = ValueConverters::create();
        $converters->unregister('int2');

        static::assertFalse($converters->has('int2'));
        static::assertInstanceOf(IntegerConverter::class, $converters->forTypeName('int4'));
    }
}
