<?php

declare(strict_types=1);

namespace Flow\PostgreSql\Tests\Unit\Client\Types\Converter;

use Flow\PostgreSql\Client\Exception\ValueConversionException;
use Flow\PostgreSql\Client\Types\Converter\Int8Converter;
use Flow\PostgreSql\Client\Types\ValueType;
use PHPUnit\Framework\Attributes\TestWith;
use PHPUnit\Framework\TestCase;

use function Flow\Types\DSL\type_integer;

use const PHP_INT_SIZE;

final class Int8ConverterTest extends TestCase
{
    #[TestWith([42, '42'])]
    #[TestWith([2.0, '2'])]
    #[TestWith(['42', '42'])]
    #[TestWith([null, null])]
    public function test_it_writes_a_value(mixed $value, ?string $text): void
    {
        static::assertSame($text, new Int8Converter()->toDatabase($value));
    }

    public function test_it_refuses_an_array(): void
    {
        $this->expectExceptionObject(ValueConversionException::cannotConvert([], 'integer'));

        new Int8Converter()->toDatabase([]);
    }

    public function test_its_type_name(): void
    {
        static::assertSame([ValueType::INT8->typeName()], new Int8Converter()->supportedTypeNames());
    }

    #[TestWith(['9223372036854775807', 9223372036854775807])]
    #[TestWith(['42', 42])]
    #[TestWith(['-42', -42])]
    public function test_it_reads_the_database_text(string $text, int $value): void
    {
        if (PHP_INT_SIZE < 8) {
            static::markTestSkipped('Test requires 64-bit PHP');
        }

        static::assertSame($value, new Int8Converter()->fromDatabase($text));
    }

    public function test_it_does_not_keep_the_text(): void
    {
        if (PHP_INT_SIZE < 8) {
            static::markTestSkipped('Test requires 64-bit PHP');
        }

        static::assertFalse(new Int8Converter()->keepsText());
        static::assertNotSame('9223372036854775807', new Int8Converter()->fromDatabase('9223372036854775807'));
    }

    public function test_its_flow_type(): void
    {
        static::assertEquals(type_integer(), new Int8Converter()->flowType());
    }
}
