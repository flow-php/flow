<?php

declare(strict_types=1);

namespace Flow\PostgreSql\Tests\Unit\Client\Types;

use Flow\PostgreSql\Client\Types\ValueType;
use Generator;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;

use function array_column;
use function iterator_to_array;

final class ValueTypeTest extends TestCase
{
    /**
     * @return Generator<string, array{ValueType, string}>
     */
    public static function provide_type_names(): Generator
    {
        yield 'BIT' => [ValueType::BIT, 'bit'];
        yield 'BOOL' => [ValueType::BOOL, 'bool'];
        yield 'BOOL_ARRAY' => [ValueType::BOOL_ARRAY, '_bool'];
        yield 'BPCHAR' => [ValueType::BPCHAR, 'bpchar'];
        yield 'BYTEA' => [ValueType::BYTEA, 'bytea'];
        yield 'CHAR' => [ValueType::CHAR, 'char'];
        yield 'CIDR' => [ValueType::CIDR, 'cidr'];
        yield 'DATE' => [ValueType::DATE, 'date'];
        yield 'FLOAT4' => [ValueType::FLOAT4, 'float4'];
        yield 'FLOAT4_ARRAY' => [ValueType::FLOAT4_ARRAY, '_float4'];
        yield 'FLOAT8' => [ValueType::FLOAT8, 'float8'];
        yield 'FLOAT8_ARRAY' => [ValueType::FLOAT8_ARRAY, '_float8'];
        yield 'INET' => [ValueType::INET, 'inet'];
        yield 'INT2' => [ValueType::INT2, 'int2'];
        yield 'INT2_ARRAY' => [ValueType::INT2_ARRAY, '_int2'];
        yield 'INT4' => [ValueType::INT4, 'int4'];
        yield 'INT4_ARRAY' => [ValueType::INT4_ARRAY, '_int4'];
        yield 'INT8' => [ValueType::INT8, 'int8'];
        yield 'INT8_ARRAY' => [ValueType::INT8_ARRAY, '_int8'];
        yield 'INTERVAL' => [ValueType::INTERVAL, 'interval'];
        yield 'JSON' => [ValueType::JSON, 'json'];
        yield 'JSON_ARRAY' => [ValueType::JSON_ARRAY, '_json'];
        yield 'JSONB' => [ValueType::JSONB, 'jsonb'];
        yield 'JSONB_ARRAY' => [ValueType::JSONB_ARRAY, '_jsonb'];
        yield 'MACADDR' => [ValueType::MACADDR, 'macaddr'];
        yield 'MACADDR8' => [ValueType::MACADDR8, 'macaddr8'];
        yield 'MONEY' => [ValueType::MONEY, 'money'];
        yield 'NUMERIC' => [ValueType::NUMERIC, 'numeric'];
        yield 'OID' => [ValueType::OID, 'oid'];
        yield 'TEXT' => [ValueType::TEXT, 'text'];
        yield 'TEXT_ARRAY' => [ValueType::TEXT_ARRAY, '_text'];
        yield 'TIME' => [ValueType::TIME, 'time'];
        yield 'TIMESTAMP' => [ValueType::TIMESTAMP, 'timestamp'];
        yield 'TIMESTAMPTZ' => [ValueType::TIMESTAMPTZ, 'timestamptz'];
        yield 'TIMETZ' => [ValueType::TIMETZ, 'timetz'];
        yield 'UUID' => [ValueType::UUID, 'uuid'];
        yield 'UUID_ARRAY' => [ValueType::UUID_ARRAY, '_uuid'];
        yield 'VARBIT' => [ValueType::VARBIT, 'varbit'];
        yield 'VARCHAR' => [ValueType::VARCHAR, 'varchar'];
        yield 'VARCHAR_ARRAY' => [ValueType::VARCHAR_ARRAY, '_varchar'];
        yield 'XML' => [ValueType::XML, 'xml'];
    }

    public function test_every_case_has_a_type_name_in_the_table(): void
    {
        static::assertSame(array_column(iterator_to_array(self::provide_type_names()), 0), ValueType::cases());
    }

    #[DataProvider('provide_type_names')]
    public function test_type_name(ValueType $type, string $typeName): void
    {
        static::assertSame($typeName, $type->typeName());
    }
}
