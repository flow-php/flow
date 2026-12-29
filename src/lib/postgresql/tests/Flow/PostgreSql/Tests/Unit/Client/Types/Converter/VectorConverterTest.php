<?php

declare(strict_types=1);

namespace Flow\PostgreSql\Tests\Unit\Client\Types\Converter;

use Flow\PostgreSql\Client\Exception\ValueConversionException;
use Flow\PostgreSql\Client\Types\Converter\VectorConverter;
use PHPUnit\Framework\Attributes\TestWith;
use PHPUnit\Framework\TestCase;

use function Flow\Types\DSL\type_float;
use function Flow\Types\DSL\type_list;

use const INF;
use const NAN;

final class VectorConverterTest extends TestCase
{
    /**
     * @param list<float> $vector
     */
    #[TestWith(['[1,2.5]', [1.0, 2.5]])]
    #[TestWith(['[-1.5]', [-1.5]])]
    #[TestWith(['[1e-05,1.5e+10]', [0.00001, 15000000000.0]])]
    #[TestWith(['[0,-0.25,3]', [0.0, -0.25, 3.0]])]
    public function test_it_reads_the_database_text(string $text, array $vector): void
    {
        static::assertSame($vector, new VectorConverter('vector')->fromDatabase($text));
    }

    #[TestWith(['(1,2)'])]
    #[TestWith(['1,2'])]
    #[TestWith(['[1,2'])]
    #[TestWith(['1,2]'])]
    #[TestWith([''])]
    #[TestWith(['['])]
    #[TestWith(['[]'])]
    #[TestWith(['[1,]'])]
    #[TestWith(['[1,a]'])]
    #[TestWith(['[[1,2]]'])]
    #[TestWith(['{1:1,3:2}/5'])]
    public function test_it_refuses_a_text_that_is_not_a_vector(string $text): void
    {
        $this->expectExceptionObject(ValueConversionException::cannotRead($text, 'vector', 'a pgvector value'));

        new VectorConverter('vector')->fromDatabase($text);
    }

    #[TestWith(['(1,2)', '(1,2)'])]
    #[TestWith(['(1,2,3,4,5,6,7,8,9)', '(1,2,3,4,5,6,7,8,9)'])]
    #[TestWith(['(1,2,3,4,5,6,7,8,9,10)', '(1,2,3,4,5,6,7,8,9,1...'])]
    public function test_the_read_error_shows_the_value_and_the_next_step(string $text, string $shown): void
    {
        $this->expectException(ValueConversionException::class);
        $this->expectExceptionMessageIs(
            'Cannot read "'
            . $shown
            . '" as the PostgreSQL type "vector". Flow reads "vector" as a pgvector value. For another type with this name, call $client->converters()->unregister(\'vector\') or register a converter of your own.',
        );

        new VectorConverter('vector')->fromDatabase($text);
    }

    /**
     * @param list<float|int> $vector
     */
    #[TestWith([[1, 2], '[1,2]'])]
    #[TestWith([[1.0, 2.5], '[1,2.5]'])]
    #[TestWith([[-0.5, 0.00001], '[-0.5,1.0E-5]'])]
    public function test_it_writes_a_list_of_numbers(array $vector, string $text): void
    {
        static::assertSame($text, new VectorConverter('vector')->toDatabase($vector));
    }

    public function test_it_reads_what_it_writes(): void
    {
        $converter = new VectorConverter('vector');

        static::assertSame(
            [0.1, -2.0, 1.5e-30],
            $converter->fromDatabase((string) $converter->toDatabase([0.1, -2, 1.5e-30])),
        );
    }

    public function test_the_errors_name_the_type_of_the_converter(): void
    {
        $converter = new VectorConverter('halfvec');

        try {
            $converter->fromDatabase('(1,2)');
            static::fail('the text must be refused');
        } catch (ValueConversionException $e) {
            static::assertEquals(ValueConversionException::cannotRead('(1,2)', 'halfvec', 'a pgvector value'), $e);
        }

        $this->expectExceptionObject(ValueConversionException::cannotConvert(1, 'halfvec'));

        $converter->toDatabase(1);
    }

    #[TestWith(['[1,2]'])]
    #[TestWith(['[1, 2.5]'])]
    #[TestWith([''])]
    public function test_it_writes_a_string_as_it_is(string $text): void
    {
        static::assertSame($text, new VectorConverter('vector')->toDatabase($text));
    }

    public function test_it_writes_null_as_null(): void
    {
        static::assertNull(new VectorConverter('vector')->toDatabase(null));
    }

    #[TestWith([NAN])]
    #[TestWith([INF])]
    #[TestWith([-INF])]
    #[TestWith(['1'])]
    #[TestWith([null])]
    public function test_it_refuses_an_element_that_is_not_a_finite_number(mixed $element): void
    {
        $this->expectExceptionObject(ValueConversionException::cannotConvert($element, 'vector element'));

        new VectorConverter('vector')->toDatabase([1.0, $element]);
    }

    #[TestWith([1.5])]
    #[TestWith([['x' => 1.0]])]
    public function test_it_refuses_a_value_that_is_not_a_list(mixed $value): void
    {
        $this->expectExceptionObject(ValueConversionException::cannotConvert($value, 'vector'));

        new VectorConverter('vector')->toDatabase($value);
    }

    public function test_its_type_names_and_flow_type(): void
    {
        static::assertSame(['vector'], new VectorConverter('vector')->supportedTypeNames());
        static::assertSame(['halfvec'], new VectorConverter('halfvec')->supportedTypeNames());
        static::assertEquals(type_list(type_float()), new VectorConverter('vector')->flowType());
    }

    public function test_it_does_not_keep_the_text(): void
    {
        static::assertFalse(new VectorConverter('vector')->keepsText());
        static::assertNotSame('[1,2]', new VectorConverter('vector')->fromDatabase('[1,2]'));
    }
}
