<?php

declare(strict_types=1);

namespace Flow\Types\Tests\Unit\Type\Logical;

use DateTimeZone;
use Flow\Types\Exception\CastingException;
use Flow\Types\Exception\InvalidTypeException;
use Flow\Types\Type;
use Generator;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\Attributes\TestWith;
use PHPUnit\Framework\TestCase;
use stdClass;

use function Flow\Types\DSL\type_float;
use function Flow\Types\DSL\type_from_array;
use function Flow\Types\DSL\type_integer;
use function Flow\Types\DSL\type_list;
use function Flow\Types\DSL\type_map;
use function Flow\Types\DSL\type_string;

use const PHP_INT_MAX;
use const PHP_INT_MIN;

final class MapTypeTest extends TestCase
{
    public static function assert_data_provider(): Generator
    {
        yield 'valid map with integer keys' => [
            'value' => [1 => 'a', 2 => 'b'],
            'mapType' => type_map(type_integer(), type_string()),
            'exceptionClass' => null,
        ];

        yield 'valid map with sequential keys' => [
            'value' => [0 => 'a', 1 => 'b'],
            'mapType' => type_map(type_integer(), type_string()),
            'exceptionClass' => null,
        ];

        yield 'valid map with non-sequential integer keys' => [
            'value' => [100 => 'a', 99 => 'b'],
            'mapType' => type_map(type_integer(), type_string()),
            'exceptionClass' => null,
        ];

        yield 'invalid string' => [
            'value' => 'string',
            'mapType' => type_map(type_integer(), type_string()),
            'exceptionClass' => InvalidTypeException::class,
        ];

        yield 'invalid UUID string' => [
            'value' => '49e952c8-80ec-4910-a1d6-a19bd46b163d',
            'mapType' => type_map(type_integer(), type_string()),
            'exceptionClass' => InvalidTypeException::class,
        ];

        yield 'invalid boolean' => [
            'value' => false,
            'mapType' => type_map(type_integer(), type_string()),
            'exceptionClass' => InvalidTypeException::class,
        ];

        yield 'invalid float' => [
            'value' => 124.25,
            'mapType' => type_map(type_integer(), type_string()),
            'exceptionClass' => InvalidTypeException::class,
        ];

        yield 'invalid map with string keys for integer key type' => [
            'value' => ['a' => 'a', 'b' => 'b'],
            'mapType' => type_map(type_integer(), type_string()),
            'exceptionClass' => InvalidTypeException::class,
        ];

        yield 'invalid object' => [
            'value' => new stdClass(),
            'mapType' => type_map(type_integer(), type_string()),
            'exceptionClass' => InvalidTypeException::class,
        ];

        yield 'invalid DateTimeZone' => [
            'value' => new DateTimeZone('UTC'),
            'mapType' => type_map(type_integer(), type_string()),
            'exceptionClass' => InvalidTypeException::class,
        ];
    }

    public static function cast_data_provider(): Generator
    {
        yield 'map of ints to map of floats' => [
            'value' => ['a' => 1, 'b' => 2, 'c' => 3],
            'mapType' => type_map(type_string(), type_float()),
            'expected' => ['a' => 1.0, 'b' => 2.0, 'c' => 3.0],
            'exceptionClass' => null,
        ];

        yield 'map of string to ints into map of int to float' => [
            'value' => ['a' => 1, 'b' => 2, 'c' => 3],
            'mapType' => type_map(type_integer(), type_float()),
            'expected' => null,
            'exceptionClass' => CastingException::class,
        ];

        yield 'JSON string payload casts element-wise' => [
            'value' => '{"a":"1"}',
            'mapType' => type_map(type_string(), type_integer()),
            'expected' => ['a' => 1],
            'exceptionClass' => null,
        ];

        yield 'malformed JSON string payload' => [
            'value' => '{invalid',
            'mapType' => type_map(type_string(), type_integer()),
            'expected' => null,
            'exceptionClass' => CastingException::class,
        ];
    }

    public static function is_valid_data_provider(): Generator
    {
        yield 'valid map with string keys and string values' => [
            'value' => ['one' => 'two'],
            'mapType' => type_map(type_string(), type_string()),
            'expected' => true,
        ];

        yield 'valid map with integer keys and list values' => [
            'value' => [[1, 2], [3, 4]],
            'mapType' => type_map(type_integer(), type_list(type_integer())),
            'expected' => true,
        ];

        yield 'valid complex nested map' => [
            'value' => [0 => ['one' => [1, 2]], 1 => ['two' => [3, 4]]],
            'mapType' => type_map(type_integer(), type_map(type_string(), type_list(type_integer()))),
            'expected' => true,
        ];

        yield 'invalid map with string keys for integer key type' => [
            'value' => ['one' => 'two'],
            'mapType' => type_map(type_integer(), type_string()),
            'expected' => false,
        ];

        yield 'invalid indexed array for map' => [
            'value' => [1, 2],
            'mapType' => type_map(type_integer(), type_string()),
            'expected' => false,
        ];

        yield 'invalid integer' => [
            'value' => 123,
            'mapType' => type_map(type_string(), type_string()),
            'expected' => false,
        ];
    }

    /**
     * @param null|class-string<\Throwable> $exceptionClass
     */
    #[DataProvider('assert_data_provider')]
    public function test_assert(mixed $value, Type $mapType, ?string $exceptionClass = null): void
    {
        if ($exceptionClass !== null) {
            $this->expectException($exceptionClass);
            $mapType->assert($value);
        } else {
            static::assertIsArray($mapType->assert($value));
        }
    }

    public function test_a_null_value_is_not_an_empty_string(): void
    {
        $this->expectException(CastingException::class);

        type_map(type_string(), type_string())->cast(['k' => null]);
    }

    /**
     * @param null|class-string<\Throwable> $exceptionClass
     */
    #[DataProvider('cast_data_provider')]
    public function test_cast(mixed $value, Type $mapType, mixed $expected, ?string $exceptionClass): void
    {
        if ($exceptionClass !== null) {
            $this->expectException($exceptionClass);
            $mapType->cast($value);
        } else {
            static::assertSame($expected, $mapType->cast($value));
        }
    }

    #[DataProvider('is_valid_data_provider')]
    public function test_is_valid(mixed $value, Type $mapType, bool $expected): void
    {
        static::assertSame($expected, $mapType->isValid($value));
    }

    public function test_normalization(): void
    {
        $type = type_map(type_string(), type_integer());
        $normalized = $type->normalize();
        $recreated = type_from_array($normalized);

        static::assertEquals($type, $recreated);
    }

    public function test_to_string(): void
    {
        static::assertSame('map<string, string>', type_map(type_string(), type_string())->toString());
    }

    #[TestWith(['1'])]
    #[TestWith(['-1'])]
    #[TestWith(['0'])]
    #[TestWith(['01'])]
    #[TestWith(['-0'])]
    #[TestWith(['1.5'])]
    #[TestWith([' 1'])]
    #[TestWith(['1e3'])]
    #[TestWith(['9223372036854775807'])]
    #[TestWith(['9223372036854775808'])]
    #[TestWith(['-9223372036854775808'])]
    #[TestWith([''])]
    public function test_every_array_key_is_valid_under_a_string_key_type(string $key): void
    {
        $type = type_map(type_string(), type_string());

        static::assertTrue($type->isValid([$key => 'a', 'b' => 'c']));
        static::assertSame([$key => 'a', 'b' => 'c'], $type->assert([$key => 'a', 'b' => 'c']));
        static::assertSame([$key => 'a', 'b' => 'c'], $type->cast([$key => 'a', 'b' => 'c']));
        static::assertSame([$key => 'a', 'b' => 'c'], $type->cast('{"' . $key . '":"a","b":"c"}'));
    }

    public function test_the_value_under_an_integer_key_is_checked(): void
    {
        static::assertFalse(type_map(type_string(), type_string())->isValid([1 => 5]));
    }

    #[TestWith(['01'])]
    #[TestWith(['-0'])]
    #[TestWith(['1.5'])]
    #[TestWith([' 1'])]
    #[TestWith(['1e3'])]
    #[TestWith(['9223372036854775808'])]
    public function test_cast_refuses_a_string_key_under_an_integer_key_type(string $key): void
    {
        $type = type_map(type_integer(), type_string());

        static::assertFalse($type->isValid([$key => 'a']));

        try {
            $type->cast([$key => 'a']);
            static::fail('Expected CastingException');
        } catch (CastingException $e) {
            static::assertSame('Can\'t cast "array" into "map<integer, string>" type', $e->getMessage());
            static::assertInstanceOf(InvalidTypeException::class, $e->getPrevious());
            static::assertSame(
                'Expected type "map<integer, string>", got "structure{' . $key . ': string}".',
                $e->getPrevious()->getMessage(),
            );
        }
    }

    public function test_cast_refuses_an_empty_key_under_an_integer_key_type(): void
    {
        $this->expectException(CastingException::class);
        $this->expectExceptionMessageIsOrContains('Can\'t cast "array" into "map<integer, string>" type');

        type_map(type_integer(), type_string())->cast(['' => 'a']);
    }

    #[TestWith(['{"01":"a"}'])]
    #[TestWith(['{"-0":"a"}'])]
    #[TestWith(['{"1.5":"a"}'])]
    #[TestWith(['{" 1":"a"}'])]
    #[TestWith(['{"1e3":"a"}'])]
    #[TestWith(['{"9223372036854775808":"a"}'])]
    #[TestWith(['{"":"a"}'])]
    public function test_cast_refuses_a_string_key_of_a_json_text_under_an_integer_key_type(string $json): void
    {
        $this->expectException(CastingException::class);

        type_map(type_integer(), type_string())->cast($json);
    }

    #[TestWith([1])]
    #[TestWith([-1])]
    #[TestWith([0])]
    #[TestWith([PHP_INT_MAX])]
    #[TestWith([PHP_INT_MIN])]
    public function test_cast_keeps_an_integer_key(int $key): void
    {
        $type = type_map(type_integer(), type_string());

        static::assertSame([$key => 'a'], $type->cast([$key => 'a']));
        static::assertSame([$key => 'a'], $type->cast([(string) $key => 'a']));
        static::assertSame([$key => 'a'], $type->cast('{"' . $key . '":"a"}'));
    }
}
