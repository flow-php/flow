<?php

declare(strict_types=1);

namespace Flow\ClickHouse\Tests\Unit\Exception;

use Flow\ClickHouse\Exception\TypeMappingException;
use Flow\Types\Type;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;
use RuntimeException;

use function Flow\Types\DSL\type_integer;
use function Flow\Types\DSL\type_list;
use function Flow\Types\DSL\type_map;
use function Flow\Types\DSL\type_optional;
use function Flow\Types\DSL\type_string;
use function Flow\Types\DSL\type_structure;

final class TypeMappingExceptionTest extends TestCase
{
    public function test_column(): void
    {
        $previous = TypeMappingException::noFlowType('JSON');
        $e = TypeMappingException::column('data', $previous);

        static::assertSame('Column "data": ClickHouse type "JSON" has no Flow type.', $e->getMessage());
        static::assertSame($previous, $e->getPrevious());
    }

    /**
     * @return iterable<string, array{TypeMappingException, string}>
     */
    public static function full_sentences(): iterable
    {
        yield 'broken type' => [
            TypeMappingException::brokenType('Array(String'),
            'ClickHouse type "Array(String" is not a complete ClickHouse type.',
        ];
        yield 'fraction' => [
            TypeMappingException::fractionTooLong('DateTime64(9)'),
            'ClickHouse type "DateTime64(9)" has more than 6 fractional digits, and Flow keeps at most 6.',
        ];
        yield 'map key' => [
            TypeMappingException::mapKey('uuid'),
            'Flow type "uuid" cannot be the key of a map. Flow map keys are strings or integers.',
        ];
        yield 'no ClickHouse type' => [
            TypeMappingException::noClickHouseType('mixed'),
            'Flow type "mixed" has no ClickHouse type. Give the class of the Flow type one in TypesMap: new TypesMap(clickHouseTypes: [<class> => \'String\']).',
        ];
        yield 'no Flow type' => [
            TypeMappingException::noFlowType('JSON'),
            'ClickHouse type "JSON" has no Flow type.',
        ];
        yield 'no precision' => [
            TypeMappingException::noPrecision('numeric-string'),
            'Flow type "numeric-string" needs a precision in ClickHouse. Give it a type in TypesMap: new TypesMap(clickHouseTypes: [NumericStringType::class => \'Decimal(18, 2)\']), or \'String\'.',
        ];
        yield 'no nullable form' => [
            TypeMappingException::noNullableForm('?list<string>', new RuntimeException('No form.')),
            'Flow type "?list<string>" is nullable. No form.',
        ];
        yield 'offset zone' => [
            TypeMappingException::offsetZone('+02:00'),
            'A datetime of Flow has the offset "+02:00" as its time zone, and ClickHouse knows only named zones. Use a named zone, for example "Europe/Warsaw" or "UTC".',
        ];
        yield 'optional field' => [
            TypeMappingException::optionalField('structure{note?: string}', 'note'),
            'Flow type "structure{note?: string}" has the optional field "note", and a ClickHouse Tuple has all fields. Make the field a nullable one.',
        ];
        yield 'unnamed tuple element' => [
            TypeMappingException::unnamedTupleElement('Tuple(UInt8, String)', 'UInt8'),
            'ClickHouse type "Tuple(UInt8, String)" has the element "UInt8" without a name, and Flow needs a name for each tuple element.',
        ];
        yield 'time zone' => [
            TypeMappingException::unknownTimeZone(
                "DateTime('Mars/Olympus')",
                'Mars/Olympus',
                new RuntimeException('no zone'),
            ),
            'ClickHouse type "DateTime(\'Mars/Olympus\')" has the time zone "Mars/Olympus", which Flow does not know.',
        ];
    }

    #[DataProvider('full_sentences')]
    public function test_each_message_is_a_full_sentence(TypeMappingException $e, string $message): void
    {
        static::assertSame($message, $e->getMessage());
    }

    /**
     * @return iterable<string, array{Type<mixed>, mixed, ?int}>
     */
    public static function map_keys(): iterable
    {
        $map = type_map(type_string(), type_integer());

        yield 'map' => [$map, ['a' => 1, 7 => 2], 7];
        yield 'optional map' => [type_optional($map), [-7 => 2], -7];
        yield 'list of maps' => [type_list($map), [['a' => 1], [7 => 2]], 7];
        yield 'map of maps' => [type_map(type_integer(), $map), [1 => ['a' => 1], 2 => [7 => 2]], 7];
        yield 'structure' => [
            type_structure(['id' => type_integer(), 'tags' => $map]),
            ['id' => 1, 'tags' => [7 => 2]],
            7,
        ];
        yield 'list of structures' => [type_list(type_structure(['tags' => $map])), [['tags' => [7 => 2]]], 7];
        yield 'text keys' => [$map, ['a' => 1, '01' => 2], null];
        yield 'empty map' => [$map, [], null];
        yield 'integer keys' => [type_map(type_integer(), type_integer()), [7 => 2], null];
        yield 'no value' => [type_optional($map), null, null];
        yield 'structure without the field' => [type_structure(['tags' => $map]), ['id' => 1], null];
        yield 'list' => [type_list(type_integer()), [1, 2], null];
    }

    /**
     * @param Type<mixed> $type
     */
    #[DataProvider('map_keys')]
    public function test_a_text_key_of_a_map_that_became_an_integer(Type $type, mixed $value, ?int $key): void
    {
        $e = TypeMappingException::forIntegerMapKey(['id' => type_integer(), 'v' => $type, 'missing' => $type], [
            'id' => 1,
            'v' => $value,
        ]);

        if ($key === null) {
            static::assertNull($e);

            return;
        }

        static::assertSame(
            "Column \"v\" is a Map with text keys, and PHP turned the key \"{$key}\" into an integer, which map<string, ...> of Flow does not accept. Change the keys in the query, for example mapApply((k, v) -> (concat('k_', k), v), `v`), or read the column as text with toJSONString(`v`).",
            $e?->getMessage(),
        );
    }
}
