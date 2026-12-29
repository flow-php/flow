<?php

declare(strict_types=1);

namespace Flow\PostgreSql\Tests\Unit\Client\Types\Converter;

use DateInterval;
use DateTimeImmutable;
use Flow\PostgreSql\Client\Exception\ValueConversionException;
use Flow\PostgreSql\Client\Types\Converter\StringConverter;
use Flow\PostgreSql\Client\Types\ValueConverters;
use Flow\PostgreSql\Client\Types\ValueType;
use Flow\PostgreSql\Tests\Fixtures\Converter\MarkedTextConverter;
use Flow\PostgreSql\Tests\Fixtures\Converter\Mood;
use Generator;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\Attributes\TestWith;
use PHPUnit\Framework\TestCase;
use RoundingMode;
use stdClass;

use function Flow\Types\DSL\type_string;

use const INF;

final class StringConverterTest extends TestCase
{
    public static function provide_invalid_values(): Generator
    {
        yield 'array' => [['array']];
        yield 'object' => [new stdClass()];
    }

    public static function provide_valid_values(): Generator
    {
        yield 'string' => ['hello world', 'hello world'];
        yield 'empty string' => ['', ''];
        yield 'integer' => [42, '42'];
        yield 'float' => [3.14, '3.14'];
        yield 'boolean true' => [true, '1'];
        yield 'boolean false' => [false, ''];
        yield 'unicode' => ['日本語テキスト', '日本語テキスト'];
        yield 'emoji' => ['Hello 👋 World 🌍', 'Hello 👋 World 🌍'];
        yield 'special chars' => ['!@#$%^&*()_+-=[]{}|;:,.<>?', '!@#$%^&*()_+-=[]{}|;:,.<>?'];
        yield 'single quote' => ["It's a test", "It's a test"];
        yield 'double quote' => ['"quoted"', '"quoted"'];
        yield 'backslash' => ['path\\to\\file', 'path\\to\\file'];
        yield 'newline' => ["line1\nline2", "line1\nline2"];
        yield 'tab' => ["col1\tcol2", "col1\tcol2"];
        yield 'carriage return' => ["line1\r\nline2", "line1\r\nline2"];
        yield 'whitespace only' => ['   ', '   '];
        yield 'null byte' => ["before\x00after", "before\x00after"];
        yield 'mixed unicode and ascii' => ['Hello мир 世界', 'Hello мир 世界'];
        yield 'negative integer' => [-42, '-42'];
        yield 'negative float' => [-3.14, '-3.14'];
        yield 'scientific notation float' => [1.5e10, '15000000000'];
        yield 'zero' => [0, '0'];
        yield 'zero float' => [0.0, '0'];
    }

    #[DataProvider('provide_invalid_values')]
    public function test_invalid_value_throws_exception(mixed $value): void
    {
        $converter = new StringConverter(new ValueConverters());
        $this->expectException(ValueConversionException::class);
        $converter->toDatabase($value);
    }

    public function test_null_handling(): void
    {
        $converter = new StringConverter(new ValueConverters());
        static::assertNull($converter->toDatabase(null));
    }

    public function test_stringable_object_conversion(): void
    {
        $converter = new StringConverter(new ValueConverters());
        $stringable = new class {
            public function __toString(): string
            {
                return 'stringable';
            }
        };
        static::assertSame('stringable', $converter->toDatabase($stringable));
    }

    public function test_its_type_names_are_the_names_it_gets(): void
    {
        static::assertSame(
            ['text', 'citext'],
            new StringConverter(new ValueConverters(), 'text', 'citext')->supportedTypeNames(),
        );
        static::assertSame([], new StringConverter(new ValueConverters())->supportedTypeNames());
    }

    /**
     * @return Generator<string, array{mixed, string}>
     */
    public static function provide_values_with_a_natural_type(): Generator
    {
        yield 'true' => [true, 't'];
        yield 'false' => [false, 'f'];
        yield 'integer' => [5, '5'];
        yield 'float' => [1.5, '1.5'];
        yield 'infinity' => [INF, 'Infinity'];
        yield 'datetime' => [new DateTimeImmutable('2026-01-02 03:04:05+00:00'), '2026-01-02 03:04:05.000000'];
        yield 'datetime with an offset' => [
            new DateTimeImmutable('2026-01-02 03:04:05+02:00'),
            '2026-01-02 01:04:05.000000',
        ];
        yield 'interval' => [new DateInterval('PT3H4M5S'), '03:04:05'];
        yield 'list' => [[1, 2], '[1,2]'];
        yield 'map' => [['a' => 1], '{"a":1}'];
        yield 'string backed enum' => [Mood::HAPPY, 'happy'];
        yield 'int backed enum' => [ValueType::INT4, '23'];
        yield 'unit enum' => [RoundingMode::HalfEven, 'HalfEven'];
    }

    #[DataProvider('provide_values_with_a_natural_type')]
    public function test_it_writes_a_value_with_the_converter_of_its_natural_type(mixed $value, string $text): void
    {
        static::assertSame($text, ValueConverters::create()->forTypeName('text')->toDatabase($value));
        static::assertSame($text, new StringConverter(ValueConverters::create())->toDatabase($value));
    }

    #[DataProvider('provide_values_with_a_natural_type')]
    public function test_an_unregistered_type_is_written_as_a_text_column(mixed $value, string $text): void
    {
        static::assertSame($text, ValueConverters::create()->forTypeName('mood')->toDatabase($value));
    }

    #[DataProvider('provide_values_with_a_natural_type')]
    public function test_a_replaced_text_converter_delegates_to_the_default_one(mixed $value, string $text): void
    {
        $converters = ValueConverters::create();
        $converters->register(new MarkedTextConverter($converters));

        static::assertSame($text, $converters->forTypeName('text')->toDatabase($value));
        static::assertSame($text, $converters->forTypeName('varchar')->toDatabase($value));
    }

    public function test_a_replaced_text_converter_without_the_defaults_writes_a_boolean_as_php_does(): void
    {
        $converters = new ValueConverters();
        $converters->register(new MarkedTextConverter($converters));

        static::assertSame('1', $converters->forTypeName('text')->toDatabase(true));
    }

    public function test_one_text_converter_for_text_and_bool_writes_a_boolean_as_php_does(): void
    {
        $converters = new ValueConverters();
        $converters->register(new StringConverter($converters, 'bool'));

        static::assertSame('1', $converters->forTypeName('bool')->toDatabase(true));
        static::assertSame('1', $converters->forTypeName('text')->toDatabase(true));
    }

    #[TestWith([new DateTimeImmutable('2026-01-02')])]
    #[TestWith([new DateInterval('PT1H')])]
    #[TestWith([[1]])]
    #[TestWith([new stdClass()])]
    public function test_it_refuses_a_value_whose_natural_type_has_no_converter(mixed $value): void
    {
        $this->expectExceptionObject(ValueConversionException::cannotConvert($value, 'string'));

        new ValueConverters()
            ->forTypeName('text')
            ->toDatabase($value);
    }

    #[DataProvider('provide_valid_values')]
    public function test_to_database(mixed $input, string $expected): void
    {
        $converter = new StringConverter(new ValueConverters());
        static::assertSame($expected, $converter->toDatabase($input));
    }

    #[TestWith(['some value'])]
    #[TestWith([''])]
    #[TestWith(['{"a":1}'])]
    public function test_it_keeps_the_text_on_a_read(string $text): void
    {
        static::assertTrue(new StringConverter(new ValueConverters())->keepsText());
        static::assertSame($text, new StringConverter(new ValueConverters())->fromDatabase($text));
    }

    public function test_its_flow_type(): void
    {
        static::assertEquals(type_string(), new StringConverter(new ValueConverters())->flowType());
    }
}
