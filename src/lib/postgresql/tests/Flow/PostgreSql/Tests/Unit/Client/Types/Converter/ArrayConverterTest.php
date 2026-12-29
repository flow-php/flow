<?php

declare(strict_types=1);

namespace Flow\PostgreSql\Tests\Unit\Client\Types\Converter;

use Flow\PostgreSql\Client\Exception\ValueConversionException;
use Flow\PostgreSql\Client\Types\Converter\ArrayConverter;
use Flow\PostgreSql\Client\Types\Converter\HstoreCodec;
use Flow\PostgreSql\Client\Types\Converter\TextCodec;
use Flow\PostgreSql\Client\Types\Converter\VectorCodec;
use PHPUnit\Framework\TestCase;

final class ArrayConverterTest extends TestCase
{
    public function test_it_writes_hstore_elements_and_a_null_element(): void
    {
        static::assertSame('{"\"a\"=>\"1\", \"n\"=>NULL",NULL,""}', new ArrayConverter(
            new HstoreCodec(),
            'hstore',
        )->toDatabase([
            ['a' => '1', 'n' => null],
            null,
            [],
        ]));
    }

    public function test_it_writes_text_elements_with_a_comma_and_a_quote(): void
    {
        static::assertSame('{Foo,"b,c","d\"e","NULL"}', new ArrayConverter(
            new TextCodec('citext'),
            'citext',
        )->toDatabase(['Foo', 'b,c', 'd"e', 'NULL']));
    }

    public function test_an_element_that_is_a_list_goes_to_the_element_converter(): void
    {
        static::assertSame('{"[1,2]","[3,4.5]"}', new ArrayConverter(new VectorCodec('vector'), 'vector')->toDatabase([
            [1, 2],
            [3.0, 4.5],
        ]));
    }

    public function test_an_empty_list_is_an_empty_array(): void
    {
        static::assertSame('{}', new ArrayConverter(new HstoreCodec(), 'hstore')->toDatabase([]));
    }

    public function test_it_writes_null_as_null(): void
    {
        static::assertNull(new ArrayConverter(new HstoreCodec(), 'hstore')->toDatabase(null));
    }

    public function test_it_refuses_a_value_that_is_not_an_array(): void
    {
        $this->expectExceptionObject(ValueConversionException::cannotConvert('a', '_citext'));

        new ArrayConverter(new TextCodec('citext'), 'citext')->toDatabase('a');
    }

    public function test_its_type_name_is_the_array_type_of_the_element(): void
    {
        static::assertSame(['_citext'], new ArrayConverter(new TextCodec('citext'), 'citext')->supportedTypeNames());
    }
}
