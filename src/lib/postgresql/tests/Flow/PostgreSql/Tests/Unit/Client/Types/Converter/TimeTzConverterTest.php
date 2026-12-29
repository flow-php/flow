<?php

declare(strict_types=1);

namespace Flow\PostgreSql\Tests\Unit\Client\Types\Converter;

use DateTimeImmutable;
use Flow\PostgreSql\Client\Exception\ValueConversionException;
use Flow\PostgreSql\Client\Types\Converter\TimeTzConverter;
use Flow\PostgreSql\Client\Types\ValueType;
use PHPUnit\Framework\Attributes\TestWith;
use PHPUnit\Framework\TestCase;

use function Flow\Types\DSL\type_time;

final class TimeTzConverterTest extends TestCase
{
    #[TestWith(['14:30:45+02:00', '14:30:45+02:00'])]
    #[TestWith([null, null])]
    public function test_it_writes_a_value(mixed $value, ?string $text): void
    {
        static::assertSame($text, new TimeTzConverter()->toDatabase($value));
    }

    public function test_it_writes_a_datetime_as_its_clock_time(): void
    {
        static::assertSame(
            '14:30:45.123456',
            new TimeTzConverter()->toDatabase(new DateTimeImmutable('2024-01-15 14:30:45.123456')),
        );
    }

    public function test_it_refuses_an_array(): void
    {
        $this->expectExceptionObject(ValueConversionException::cannotConvert([], 'time'));

        new TimeTzConverter()->toDatabase([]);
    }

    public function test_its_type_name(): void
    {
        static::assertSame([ValueType::TIMETZ->typeName()], new TimeTzConverter()->supportedTypeNames());
    }

    #[TestWith(['12:34:56+02', '12:34:56'])]
    #[TestWith(['12:34:56-05:30', '12:34:56'])]
    #[TestWith(['12:34:56.123456+01:02:03', '12:34:56.123456'])]
    public function test_it_reads_the_database_text(string $text, string $value): void
    {
        static::assertSame($value, new TimeTzConverter()->fromDatabase($text));
    }

    public function test_it_does_not_keep_the_text(): void
    {
        static::assertFalse(new TimeTzConverter()->keepsText());
        static::assertNotSame('12:34:56+02', new TimeTzConverter()->fromDatabase('12:34:56+02'));
    }

    public function test_its_flow_type(): void
    {
        static::assertEquals(type_time(), new TimeTzConverter()->flowType());
    }
}
