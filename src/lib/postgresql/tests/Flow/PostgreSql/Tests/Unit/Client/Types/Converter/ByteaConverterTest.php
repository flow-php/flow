<?php

declare(strict_types=1);

namespace Flow\PostgreSql\Tests\Unit\Client\Types\Converter;

use Flow\PostgreSql\Client\Exception\ValueConversionException;
use Flow\PostgreSql\Client\Types\Converter\ByteaConverter;
use Flow\PostgreSql\Client\Types\ValueConverter;
use Flow\PostgreSql\Client\Types\ValueConverters;
use Flow\PostgreSql\Client\Types\ValueType;
use Generator;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\Attributes\TestWith;
use PHPUnit\Framework\TestCase;
use stdClass;

use function bin2hex;
use function Flow\Types\DSL\type_string;

final class ByteaConverterTest extends TestCase
{
    public static function provide_valid_values(): Generator
    {
        yield 'simple text' => ['simple text', '\x' . bin2hex('simple text')];
        yield 'hello' => ['hello', '\x' . bin2hex('hello')];
        yield 'empty string' => ['', '\x'];
        yield 'binary with null byte' => ["hello\x00world", '\x' . bin2hex("hello\x00world")];
        yield 'binary with special bytes' => ["\x01\x02\x03\xff\xfe", '\x' . bin2hex("\x01\x02\x03\xff\xfe")];
        yield 'unicode characters' => ['日本語テスト', '\x' . bin2hex('日本語テスト')];
        yield 'emoji' => ['Hello 🎉 World', '\x' . bin2hex('Hello 🎉 World')];
        yield 'newlines and tabs' => ["line1\nline2\ttab", '\x' . bin2hex("line1\nline2\ttab")];
        yield 'backslash' => ['path\\to\\file', '\x' . bin2hex('path\\to\\file')];
        yield 'single quote' => ["it's a test", '\x' . bin2hex("it's a test")];
        yield 'double quote' => ['say "hello"', '\x' . bin2hex('say "hello"')];
    }

    #[TestWith([12_345, '12345'])]
    #[TestWith([3.14, '3.14'])]
    #[TestWith([true, 't'])]
    #[TestWith([['a' => 1], '{"a":1}'])]
    public function test_it_writes_a_value_that_is_not_a_string_as_a_text_column_does(mixed $value, string $text): void
    {
        static::assertSame($text, new ByteaConverter(ValueConverters::create())->toDatabase($value));
    }

    public function test_it_refuses_an_object(): void
    {
        $this->expectExceptionObject(ValueConversionException::cannotConvert(new stdClass(), 'string'));

        new ByteaConverter(ValueConverters::create())->toDatabase(new stdClass());
    }

    public function test_a_replaced_text_converter_gets_every_value_but_a_string(): void
    {
        $converters = ValueConverters::create();
        $text = static::createStub(ValueConverter::class);
        $text->method('supportedTypeNames')->willReturn(['text']);
        $text->method('toDatabase')->willReturn('replaced');
        $converters->register($text);

        static::assertSame('replaced', $converters->forTypeName('bytea')->toDatabase(5));
        static::assertSame('\\x61', $converters->forTypeName('bytea')->toDatabase('a'));
    }

    public function test_null_handling(): void
    {
        $converter = new ByteaConverter(new ValueConverters());
        static::assertNull($converter->toDatabase(null));
    }

    public function test_supported_types(): void
    {
        $converter = new ByteaConverter(new ValueConverters());
        static::assertContains(ValueType::BYTEA->typeName(), $converter->supportedTypeNames());
    }

    #[DataProvider('provide_valid_values')]
    public function test_to_database(string $input, string $expected): void
    {
        $converter = new ByteaConverter(new ValueConverters());
        static::assertSame($expected, $converter->toDatabase($input));
    }

    #[TestWith(['\\x68656c6c6f', 'hello'])]
    #[TestWith(['\\x', ''])]
    public function test_it_reads_the_database_text(string $text, string $value): void
    {
        static::assertSame($value, new ByteaConverter(new ValueConverters())->fromDatabase($text));
    }

    public function test_it_does_not_keep_the_text(): void
    {
        static::assertFalse(new ByteaConverter(new ValueConverters())->keepsText());
        static::assertNotSame(
            '\\x68656c6c6f',
            new ByteaConverter(new ValueConverters())->fromDatabase('\\x68656c6c6f'),
        );
    }

    public function test_it_refuses_a_text_that_is_not_hex(): void
    {
        $this->expectExceptionObject(ValueConversionException::invalidByteaData('hello\\000'));

        new ByteaConverter(new ValueConverters())->fromDatabase('hello\\000');
    }

    public function test_its_flow_type(): void
    {
        static::assertEquals(type_string(), new ByteaConverter(new ValueConverters())->flowType());
    }
}
