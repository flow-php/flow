<?php

declare(strict_types=1);

namespace Flow\ClickHouse\Tests\Unit\Exception;

use Flow\ClickHouse\Exception\TypeMappingException;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;
use RuntimeException;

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
}
