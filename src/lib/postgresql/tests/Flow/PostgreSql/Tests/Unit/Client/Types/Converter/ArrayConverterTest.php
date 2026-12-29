<?php

declare(strict_types=1);

namespace Flow\PostgreSql\Tests\Unit\Client\Types\Converter;

use DateTimeImmutable;
use Flow\PostgreSql\Client\Exception\ValueConversionException;
use Flow\PostgreSql\Client\Types\Converter\ArrayConverter;
use Flow\PostgreSql\Client\Types\Converter\HstoreConverter;
use Flow\PostgreSql\Client\Types\Converter\IntegerConverter;
use Flow\PostgreSql\Client\Types\Converter\VectorConverter;
use Flow\PostgreSql\Client\Types\ValueConverters;
use Generator;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\Attributes\TestWith;
use PHPUnit\Framework\TestCase;

use function Flow\Types\DSL\type_integer;
use function Flow\Types\DSL\type_list;
use function Flow\Types\DSL\type_optional;

use const INF;
use const NAN;

final class ArrayConverterTest extends TestCase
{
    /**
     * @return Generator<string, array{string, list<mixed>, string}>
     */
    public static function provide_lists(): Generator
    {
        yield 'int4 with a null' => ['int4', [1, null, -3], '{1,NULL,-3}'];
        yield 'int4 as a float with no fraction' => ['int4', [1.0], '{1}'];
        yield 'float8' => ['float8', [1.5, 2, 0.0], '{1.5,2,0}'];
        yield 'float8 not finite' => ['float8', [NAN, INF, -INF], '{NaN,Infinity,-Infinity}'];
        yield 'bool' => ['bool', [true, false, null], '{t,f,NULL}'];
        yield 'bool as string' => ['bool', ['t', 'f'], '{t,f}'];
        yield 'text' => ['text', ['a', '', 'hello world', '日本語'], '{a,"","hello world",日本語}'];
        yield 'text to escape' => [
            'text',
            ['b,c', 'd"e', 'path\\to', '{x}', 'NULL'],
            '{"b,c","d\"e","path\\\\to","{x}","NULL"}',
        ];
        yield 'text inner list' => ['text', [[1, 2], [3]], '{"[1,2]",[3]}'];
        yield 'uuid' => ['uuid', ['550e8400-e29b-41d4-a716-446655440000'], '{550e8400-e29b-41d4-a716-446655440000}'];
        yield 'jsonb' => ['jsonb', [['a' => 1], [], null], '{"{\"a\":1}",[],NULL}'];
        yield 'jsonb string is JSON text' => ['jsonb', ['{"a":1}'], '{"{\"a\":1}"}'];
        yield 'timestamp' => [
            'timestamp',
            [new DateTimeImmutable('2026-01-02 03:04:05+00:00')],
            '{"2026-01-02 03:04:05.000000"}',
        ];
        yield 'empty' => ['int4', [], '{}'];
    }

    /**
     * @param list<mixed> $list
     */
    #[DataProvider('provide_lists')]
    public function test_it_writes_each_element_with_the_converter_of_its_type(
        string $elementType,
        array $list,
        string $text,
    ): void {
        static::assertSame(
            $text,
            new ArrayConverter(ValueConverters::create()->forTypeName($elementType), $elementType)->toDatabase($list),
        );
    }

    /**
     * @param list<mixed> $list
     */
    #[TestWith(['int4', '{1,2}', [1, 2]])]
    #[TestWith(['int4', '{{1,2},{3}}', [[1, 2], [3]]])]
    #[TestWith(['int4', '{NULL}', [null]])]
    #[TestWith(['text', '{a,b}', ['a', 'b']])]
    #[TestWith(['text', '{NULL,a}', [null, 'a']])]
    #[TestWith(['text', '{{a,NULL},{"b,c",d}}', [['a', null], ['b,c', 'd']]])]
    #[TestWith(['bool', '{t,f}', [true, false]])]
    #[TestWith(['hstore', '{"\\"a\\"=>\\"1\\""}', [['a' => '1']]])]
    #[TestWith(['hstore', '{{"\\"a\\"=>\\"1\\"",NULL}}', [[['a' => '1'], null]]])]
    #[TestWith(['vector', '{"[1,2]"}', [[1.0, 2.0]]])]
    #[TestWith(['flow_unknown_type', '{x}', ['x']])]
    #[TestWith(['int4', '{}', []])]
    public function test_it_reads_each_element_with_the_converter_of_its_type(
        string $elementType,
        string $text,
        array $list,
    ): void {
        static::assertSame(
            $list,
            new ArrayConverter(ValueConverters::create()->forTypeName($elementType), $elementType)->fromDatabase($text),
        );
    }

    public function test_it_writes_hstore_elements_and_a_null_element(): void
    {
        static::assertSame('{"\"a\"=>\"1\", \"n\"=>NULL",NULL,""}', new ArrayConverter(
            new HstoreConverter(),
            'hstore',
        )->toDatabase([
            ['a' => '1', 'n' => null],
            null,
            [],
        ]));
    }

    public function test_an_element_that_is_a_list_goes_to_the_element_converter(): void
    {
        static::assertSame('{"[1,2]","[3,4.5]"}', new ArrayConverter(
            new VectorConverter('vector'),
            'vector',
        )->toDatabase([
            [1, 2],
            [3.0, 4.5],
        ]));
    }

    public function test_it_writes_null_as_null(): void
    {
        static::assertNull(new ArrayConverter(new IntegerConverter(), 'int4')->toDatabase(null));
    }

    #[TestWith(['{1,2}'])]
    #[TestWith(['a'])]
    public function test_it_returns_a_string_as_it_is(string $text): void
    {
        static::assertSame($text, new ArrayConverter(new IntegerConverter(), 'int4')->toDatabase($text));
    }

    #[TestWith([1])]
    #[TestWith([['a' => 1]])]
    #[TestWith([[1 => 1]])]
    public function test_it_refuses_a_value_that_is_not_a_list(mixed $value): void
    {
        $this->expectExceptionObject(ValueConversionException::cannotConvert($value, '_int4'));

        new ArrayConverter(new IntegerConverter(), 'int4')->toDatabase($value);
    }

    #[TestWith([1.5])]
    #[TestWith([[1, 2]])]
    #[TestWith([true])]
    public function test_it_refuses_an_element_that_its_converter_refuses(mixed $element): void
    {
        $this->expectExceptionObject(ValueConversionException::cannotConvert($element, 'integer'));

        new ArrayConverter(new IntegerConverter(), 'int4')->toDatabase([$element]);
    }

    public function test_it_does_not_keep_the_text(): void
    {
        static::assertFalse(new ArrayConverter(new IntegerConverter(), 'int4')->keepsText());
        static::assertFalse(
            new ValueConverters()
                ->forTypeName('_text')
                ->keepsText(),
        );
    }

    public function test_its_type_name_is_the_array_type_of_the_element(): void
    {
        static::assertSame(['_int4'], new ArrayConverter(new IntegerConverter(), 'int4')->supportedTypeNames());
    }

    public function test_its_flow_type_is_a_list_of_the_optional_element(): void
    {
        static::assertEquals(
            type_list(type_optional(type_integer())),
            new ArrayConverter(new IntegerConverter(), 'int4')->flowType(),
        );
    }
}
