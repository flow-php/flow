<?php

declare(strict_types=1);

namespace Flow\PostgreSql\Tests\Unit\Client\Types\Converter;

use Flow\PostgreSql\Client\Exception\ValueConversionException;
use Flow\PostgreSql\Client\Types\Converter\HstoreConverter;
use Generator;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\Attributes\TestWith;
use PHPUnit\Framework\TestCase;

use function Flow\Types\DSL\type_map;
use function Flow\Types\DSL\type_optional;
use function Flow\Types\DSL\type_string;

final class HstoreConverterTest extends TestCase
{
    public static function provide_database_texts(): Generator
    {
        yield 'empty text' => ['', []];
        yield 'one pair' => ['"a"=>"1"', ['a' => '1']];
        yield 'two pairs' => ['"a"=>"1", "b"=>"2"', ['a' => '1', 'b' => '2']];
        yield 'NULL value' => ['"a"=>"1", "n"=>NULL', ['a' => '1', 'n' => null]];
        yield 'NULL value before a pair' => ['"n"=>NULL, "a"=>"1"', ['n' => null, 'a' => '1']];
        yield 'quoted NULL is a text' => ['"n"=>"NULL"', ['n' => 'NULL']];
        yield 'empty key and value' => ['""=>""', ['' => '']];
        yield 'quote' => ['"a\"b"=>"c\"d"', ['a"b' => 'c"d']];
        yield 'backslash' => ['"a\\\\b"=>"c\\\\"', ['a\\b' => 'c\\']];
        yield 'arrow and comma' => ['"a=>b, c"=>"d=>e, f"', ['a=>b, c' => 'd=>e, f']];
        yield 'new line and unicode' => ["\"zażółć\"=>\"a\nb\"", ['zażółć' => "a\nb"]];
    }

    /**
     * @param array<array-key, null|string> $map
     */
    #[DataProvider('provide_database_texts')]
    public function test_it_reads_the_database_text(string $text, array $map): void
    {
        static::assertSame($map, new HstoreConverter()->fromDatabase($text));
    }

    /**
     * @param array<array-key, null|string> $map
     */
    #[DataProvider('provide_database_texts')]
    public function test_it_writes_the_same_text(string $text, array $map): void
    {
        static::assertSame($text, new HstoreConverter()->toDatabase($map));
    }

    #[TestWith(['(1,2)'])]
    #[TestWith(['"a"'])]
    #[TestWith(['"a"=>'])]
    #[TestWith(['"a"=>1'])]
    #[TestWith(['"a"=>"1'])]
    #[TestWith(['"a"=>"1\\'])]
    #[TestWith(['"a"=>"1", '])]
    #[TestWith(['"a"=>"1""b"=>"2"'])]
    #[TestWith(['"a"=>NULLS'])]
    public function test_it_refuses_a_text_that_is_not_hstore(string $text): void
    {
        $this->expectExceptionObject(ValueConversionException::cannotRead(
            $text,
            'hstore',
            'a value of the hstore extension',
        ));

        new HstoreConverter()->fromDatabase($text);
    }

    public function test_it_writes_null_as_null(): void
    {
        static::assertNull(new HstoreConverter()->toDatabase(null));
    }

    #[TestWith(['"a"=>"1"'])]
    #[TestWith(['a=>1'])]
    #[TestWith([''])]
    public function test_it_writes_a_string_as_it_is(string $text): void
    {
        static::assertSame($text, new HstoreConverter()->toDatabase($text));
    }

    public function test_it_refuses_a_value_that_is_not_a_map(): void
    {
        $this->expectExceptionObject(ValueConversionException::cannotConvert(1, 'hstore'));

        new HstoreConverter()->toDatabase(1);
    }

    public function test_a_numeric_key_is_read_as_an_integer_key(): void
    {
        static::assertSame([1 => 'x'], new HstoreConverter()->fromDatabase('"1"=>"x"'));
    }

    public function test_an_integer_key_is_written_as_its_text(): void
    {
        static::assertSame('"1"=>"x", "b"=>NULL, "-1"=>"y"', new HstoreConverter()->toDatabase([
            1 => 'x',
            'b' => null,
            -1 => 'y',
        ]));
    }

    public function test_numeric_keys_survive_the_round_trip(): void
    {
        $converter = new HstoreConverter();

        static::assertSame(
            [0 => 'x', 1 => 'y', '01' => 'z'],
            $converter->fromDatabase((string) $converter->toDatabase([0 => 'x', 1 => 'y', '01' => 'z'])),
        );
    }

    public function test_it_refuses_a_map_value_that_is_not_a_string(): void
    {
        $this->expectExceptionObject(ValueConversionException::cannotConvert(1, 'hstore value'));

        new HstoreConverter()->toDatabase(['a' => 1]);
    }

    public function test_its_type_name_and_flow_type(): void
    {
        static::assertSame(['hstore'], new HstoreConverter()->supportedTypeNames());
        static::assertEquals(type_map(type_string(), type_optional(type_string())), new HstoreConverter()->flowType());
    }

    public function test_it_does_not_keep_the_text(): void
    {
        static::assertFalse(new HstoreConverter()->keepsText());
        static::assertNotSame('"a"=>"1"', new HstoreConverter()->fromDatabase('"a"=>"1"'));
    }
}
