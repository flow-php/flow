<?php

declare(strict_types=1);

namespace Flow\PostgreSql\Tests\Unit\Client\Types\Converter;

use Flow\PostgreSql\Client\Exception\ValueConversionException;
use Flow\PostgreSql\Client\Types\Converter\DatabaseTextConverter;
use Flow\PostgreSql\Client\Types\ValueConverters;
use PHPUnit\Framework\Attributes\TestWith;
use PHPUnit\Framework\TestCase;
use Stringable;

use function Flow\Types\DSL\type_string;

final class DatabaseTextConverterTest extends TestCase
{
    #[TestWith(['citext', 'Foo, "bar"'])]
    #[TestWith(['ltree', 'a.b.c'])]
    #[TestWith(['sparsevec', '{1:1,3:2}/5'])]
    #[TestWith(['geometry', '0101000000000000000000F03F0000000000000040'])]
    #[TestWith(['geography', '0101000020E6100000000000000000F03F0000000000000040'])]
    public function test_the_text_goes_through_in_both_directions(string $typeName, string $text): void
    {
        $converter = ValueConverters::create()->reader($typeName);

        static::assertInstanceOf(DatabaseTextConverter::class, $converter);
        static::assertSame($text, $converter->fromDatabase($text));
        static::assertSame($text, $converter->toDatabase($text));
    }

    public function test_it_writes_a_stringable(): void
    {
        static::assertSame('a.b', new DatabaseTextConverter('citext')->toDatabase(new class implements Stringable {
            public function __toString(): string
            {
                return 'a.b';
            }
        }));
    }

    public function test_it_writes_null_as_null(): void
    {
        static::assertNull(new DatabaseTextConverter('citext')->toDatabase(null));
    }

    #[TestWith([['a']])]
    #[TestWith([1])]
    #[TestWith([true])]
    public function test_it_refuses_a_value_that_is_not_a_text(mixed $value): void
    {
        $this->expectExceptionObject(ValueConversionException::cannotConvert($value, 'citext'));

        new DatabaseTextConverter('citext')->toDatabase($value);
    }

    public function test_a_developer_registers_it_for_another_type(): void
    {
        $converters = ValueConverters::create();
        $lquery = new DatabaseTextConverter('lquery');
        $converters->register($lquery);

        static::assertSame($lquery, $converters->reader('lquery'));
    }

    public function test_its_type_name_and_flow_type(): void
    {
        static::assertSame(['citext'], new DatabaseTextConverter('citext')->supportedTypes());
        static::assertEquals(type_string(), new DatabaseTextConverter('citext')->flowType());
    }
}
