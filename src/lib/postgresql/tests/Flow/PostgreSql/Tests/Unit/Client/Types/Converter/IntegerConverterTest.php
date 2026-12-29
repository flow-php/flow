<?php

declare(strict_types=1);

namespace Flow\PostgreSql\Tests\Unit\Client\Types\Converter;

use Flow\PostgreSql\Client\Exception\ValueConversionException;
use Flow\PostgreSql\Client\Types\Converter\IntegerConverter;
use Flow\PostgreSql\Client\Types\ValueType;
use Generator;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\Attributes\TestWith;
use PHPUnit\Framework\TestCase;
use stdClass;

use function Flow\Types\DSL\type_integer;

use const INF;
use const NAN;

final class IntegerConverterTest extends TestCase
{
    public static function provide_invalid_values(): Generator
    {
        yield 'boolean true' => [true];
        yield 'boolean false' => [false];
        yield 'float with a fraction' => [3.7];
        yield 'float above the exact integers' => [9.0E+15];
        yield 'negative float below the exact integers' => [-9.0E+15];
        yield 'infinity' => [INF];
        yield 'not a number' => [NAN];
        yield 'array' => [['array']];
        yield 'object' => [new stdClass()];
    }

    public static function provide_valid_values(): Generator
    {
        yield 'positive integer' => [42, '42'];
        yield 'negative integer' => [-123, '-123'];
        yield 'zero' => [0, '0'];
        yield 'int2 max' => [32767, '32767'];
        yield 'int2 min' => [-32768, '-32768'];
        yield 'int4 max' => [2147483647, '2147483647'];
        yield 'int4 min' => [-2147483648, '-2147483648'];
        yield 'large int8' => [9223372036854775807, '9223372036854775807'];
        yield 'negative int8' => [-9223372036854775807, '-9223372036854775807'];
        yield 'float with no fraction' => [2.0, '2'];
        yield 'negative float with no fraction' => [-3.0, '-3'];
        yield 'negative zero float' => [-0.0, '0'];
        yield 'largest accepted float' => [8_999_999_999_999_999.0, '8999999999999999'];
        yield 'string numeric' => ['42', '42'];
        yield 'string negative' => ['-123', '-123'];
        yield 'string zero' => ['0', '0'];
    }

    #[DataProvider('provide_invalid_values')]
    public function test_invalid_value_throws_exception(mixed $value): void
    {
        $converter = new IntegerConverter();
        $this->expectException(ValueConversionException::class);
        $converter->toDatabase($value);
    }

    public function test_null_handling(): void
    {
        $converter = new IntegerConverter();
        static::assertNull($converter->toDatabase(null));
    }

    public function test_supported_types(): void
    {
        $converter = new IntegerConverter();
        $types = $converter->supportedTypeNames();

        static::assertContains(ValueType::INT2->typeName(), $types);
        static::assertContains(ValueType::INT4->typeName(), $types);
        static::assertCount(3, $types);
        static::assertContains(ValueType::OID->typeName(), $types);
    }

    #[DataProvider('provide_valid_values')]
    public function test_to_database(mixed $input, string $expected): void
    {
        $converter = new IntegerConverter();
        static::assertSame($expected, $converter->toDatabase($input));
    }

    #[TestWith(['42', 42])]
    #[TestWith(['-100', -100])]
    #[TestWith(['0', 0])]
    #[TestWith(['2147483647', 2147483647])]
    public function test_it_reads_the_database_text(string $text, int $value): void
    {
        static::assertSame($value, new IntegerConverter()->fromDatabase($text));
    }

    public function test_it_does_not_keep_the_text(): void
    {
        static::assertFalse(new IntegerConverter()->keepsText());
        static::assertNotSame('42', new IntegerConverter()->fromDatabase('42'));
    }

    public function test_its_flow_type(): void
    {
        static::assertEquals(type_integer(), new IntegerConverter()->flowType());
    }
}
