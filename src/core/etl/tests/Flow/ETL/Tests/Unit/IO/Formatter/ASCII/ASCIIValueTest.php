<?php

declare(strict_types=1);

namespace Flow\ETL\Tests\Unit\IO\Formatter\ASCII;

use DateTimeImmutable;
use Flow\ETL\IO\Formatter\ASCII\ASCIIValue;
use Flow\ETL\Tests\FlowTestCase;
use Flow\Types\Type;
use Generator;
use PHPUnit\Framework\Attributes\DataProvider;

use function Flow\Types\DSL\type_boolean;
use function Flow\Types\DSL\type_date;
use function Flow\Types\DSL\type_datetime;
use function Flow\Types\DSL\type_integer;
use function Flow\Types\DSL\type_json;
use function Flow\Types\DSL\type_string;

final class ASCIIValueTest extends FlowTestCase
{
    public static function values_with_truncating(): Generator
    {
        yield [type_string(), 'string', 'str'];
        yield [type_boolean(), false, 'fal'];
        yield [type_boolean(), true, 'tru'];
        yield [type_datetime(), new DateTimeImmutable('2023-01-01 00:00:00 UTC'), '202'];
        yield [type_json(), ['a' => 1, 'b' => 2, 'c' => ['test']], '{"a'];
    }

    public static function values_without_truncating(): Generator
    {
        yield [type_string(), 'string', 'string'];
        yield [type_integer(), 1, '1'];
        yield [type_boolean(), false, 'false'];
        yield [type_boolean(), true, 'true'];
        yield [type_datetime(), new DateTimeImmutable('2023-01-01 00:00:00 UTC'), '2023-01-01T00:00:00+00:00'];
        yield [
            type_datetime(),
            new DateTimeImmutable('2026-01-02 03:04:05.123456 UTC'),
            '2026-01-02T03:04:05.123456+00:00',
        ];
        yield [type_json(), ['a' => 1, 'b' => 2, 'c' => ['test']], '{"a":1,"b":2,"c":["test"]}'];
        yield [type_date(), new DateTimeImmutable('2026-01-02 00:00:00 UTC'), '2026-01-02'];
        yield [type_date(), new DateTimeImmutable('2026-01-02 03:04:05.123456 UTC'), '{...}'];
    }

    /**
     * @param Type<mixed> $type
     */
    #[DataProvider('values_without_truncating')]
    public function test_converting_value_to_ascii_value(Type $type, mixed $value, string $asciiValue): void
    {
        static::assertSame($asciiValue, new ASCIIValue($type, $value)->print(false));
    }

    /**
     * @param Type<mixed> $type
     */
    #[DataProvider('values_with_truncating')]
    public function test_converting_value_to_ascii_value_with_truncating(
        Type $type,
        mixed $value,
        string $asciiValue,
    ): void {
        static::assertSame($asciiValue, new ASCIIValue($type, $value)->print(3));
    }

    public function test_the_default_truncation_keeps_twenty_characters(): void
    {
        static::assertSame('abcdefghijklmnopqrst', new ASCIIValue(type_string(), 'abcdefghijklmnopqrstu')->print());
        static::assertSame(20, new ASCIIValue(type_string(), 'abcdefghijklmnopqrstu')->length());
        static::assertSame('abcdefghijklmnopqrst', new ASCIIValue(type_string(), 'abcdefghijklmnopqrst')->print());
    }

    public function test_a_zero_truncation_prints_the_whole_value(): void
    {
        static::assertSame('abcdefghijklmnopqrstu', new ASCIIValue(type_string(), 'abcdefghijklmnopqrstu')->print(0));
    }

    public function test_truncation_counts_characters_not_bytes(): void
    {
        static::assertSame('ąćę', new ASCIIValue(type_string(), 'ąćęź')->print(3));
    }

    public function test_mb_str_pad_with_a_multibyte_padding(): void
    {
        static::assertSame('żżab', ASCIIValue::mb_str_pad('ab', 4, 'ż', STR_PAD_LEFT));
        static::assertSame('abżż', ASCIIValue::mb_str_pad('ab', 4, 'ż', STR_PAD_RIGHT));
        static::assertSame('żżabżż', ASCIIValue::mb_str_pad('ab', 6, 'ż', STR_PAD_BOTH));
    }

    public function test_mb_str_pad_both_puts_the_odd_padding_on_the_right(): void
    {
        static::assertSame('0ąćę00', ASCIIValue::mb_str_pad('ąćę', 6, '0', STR_PAD_BOTH));
    }

    public function test_mb_str_pad_with_an_unknown_pad_type_returns_the_input(): void
    {
        static::assertSame('ab', ASCIIValue::mb_str_pad('ab', 4, '0', 99));
    }

    public function test_mb_str_pad(): void
    {
        static::assertSame('00ąćę', ASCIIValue::mb_str_pad('ąćę', 5, '0', STR_PAD_LEFT));

        static::assertSame('ąćę00', ASCIIValue::mb_str_pad('ąćę', 5, '0', STR_PAD_RIGHT));

        static::assertSame('0ąćę0', ASCIIValue::mb_str_pad('ąćę', 5, '0', STR_PAD_BOTH));
    }
}
