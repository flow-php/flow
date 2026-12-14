<?php

declare(strict_types=1);

namespace Flow\ETL\Adapter\Doctrine\Tests\Unit\Values\Schema;

use Doctrine\DBAL\Types\Types;
use Flow\ETL\Adapter\Doctrine\Values\Schema\TypesMap;
use Flow\ETL\Foundation\Exception\InvalidArgumentException;
use Flow\Types\Type\Logical\DateTimeType;
use Flow\Types\Type\Logical\DateType;
use Flow\Types\Type\Logical\HTMLElementType;
use Flow\Types\Type\Logical\HTMLType;
use Flow\Types\Type\Logical\JsonType;
use Flow\Types\Type\Logical\ListType;
use Flow\Types\Type\Logical\MapType;
use Flow\Types\Type\Logical\NumericStringType;
use Flow\Types\Type\Logical\StructureType;
use Flow\Types\Type\Logical\TimeType;
use Flow\Types\Type\Logical\TimeZoneType;
use Flow\Types\Type\Logical\UuidType;
use Flow\Types\Type\Logical\XMLElementType;
use Flow\Types\Type\Logical\XMLType;
use Flow\Types\Type\Native\BooleanType;
use Flow\Types\Type\Native\EnumType;
use Flow\Types\Type\Native\FloatType;
use Flow\Types\Type\Native\IntegerType;
use Flow\Types\Type\Native\StringType;
use InvalidArgumentException as BaseInvalidArgumentException;
use PHPUnit\Framework\TestCase;
use stdClass;

use function Flow\ETL\DSL\int_schema;
use function Flow\ETL\DSL\schema;
use function Flow\ETL\DSL\string_schema;
use function Flow\ETL\DSL\xml_schema;

final class TypesMapTest extends TestCase
{
    public function test_complete_dbal_to_flow_type_conversion_workflow(): void
    {
        $typesMap = new TypesMap([]);

        foreach (TypesMap::DBAL_TYPES as $dbalType => $expectedFlowType) {
            $result = $typesMap->toFlowType($dbalType);
            static::assertInstanceOf(
                $expectedFlowType,
                $result,
                "Failed to convert {$dbalType} to {$expectedFlowType}",
            );
        }
    }

    public function test_complete_flow_to_dbal_type_conversion_workflow(): void
    {
        $typesMap = new TypesMap([]);

        foreach (TypesMap::FLOW_TYPES as $flowType => $expectedDbalType) {
            $result = $typesMap->toDbalType($flowType);
            static::assertSame($expectedDbalType, $result, "Failed to convert {$flowType} to {$expectedDbalType}");
        }
    }

    public function test_constructor_accepts_a_dbal_type_name_registered_only_on_a_connection(): void
    {
        static::assertSame(
            'custom_type',
            new TypesMap([StringType::class => 'custom_type'])->toDbalType(StringType::class),
        );
    }

    public function test_constructor_refuses_an_empty_dbal_type_name(): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessageIsOrContains(
            'Doctrine DBAL type name for "' . StringType::class . '" must be a non-empty string.',
        );

        new TypesMap([
            StringType::class => '',
        ]);
    }

    public function test_constructor_validates_flow_type_class_names(): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessageIsOrContains('"InvalidClass" is not a valid type.');

        new TypesMap([
            'InvalidClass' => Types::STRING,
        ]);
    }

    public function test_constructor_validates_flow_type_with_non_string_key(): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessageIsOrContains('"stdClass" is not a valid type.');

        new TypesMap([
            stdClass::class => Types::STRING,
        ]);
    }

    public function test_constructor_with_custom_map_uses_provided_mappings(): void
    {
        $customMap = [
            StringType::class => Types::TEXT,
            IntegerType::class => Types::BIGINT,
        ];

        $typesMap = new TypesMap($customMap);

        $stringResult = $typesMap->toDbalType(StringType::class);
        $integerResult = $typesMap->toDbalType(IntegerType::class);

        static::assertSame(Types::TEXT, $stringResult);
        static::assertSame(Types::BIGINT, $integerResult);
    }

    public function test_constructor_with_empty_map_uses_default_flow_types(): void
    {
        $typesMap = new TypesMap([]);

        $result = $typesMap->toDbalType(StringType::class);

        static::assertSame(Types::STRING, $result);
    }

    public function test_constructor_with_mixed_valid_and_invalid_types(): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessageIsOrContains('"InvalidFlowType" is not a valid type.');

        new TypesMap([
            StringType::class => Types::TEXT,
            'InvalidFlowType' => Types::STRING,
        ]);
    }

    public function test_custom_mapping_overrides_default_behavior(): void
    {
        $customMap = [
            StringType::class => Types::TEXT,
            IntegerType::class => Types::BIGINT,
        ];

        $typesMap = new TypesMap($customMap);

        static::assertSame(Types::TEXT, $typesMap->toDbalType(StringType::class));
        static::assertSame(Types::BIGINT, $typesMap->toDbalType(IntegerType::class));

        $this->expectException(BaseInvalidArgumentException::class);
        $this->expectExceptionMessageIsOrContains('"' . BooleanType::class . '" is not a valid type.');

        $typesMap->toDbalType(BooleanType::class);
    }

    public function test_default_dbal_types_constant_mapping(): void
    {
        $expectedMappings = [
            Types::STRING => StringType::class,
            Types::TEXT => StringType::class,
            Types::INTEGER => IntegerType::class,
            Types::BIGINT => IntegerType::class,
            Types::SMALLINT => IntegerType::class,
            Types::FLOAT => FloatType::class,
            Types::SMALLFLOAT => FloatType::class,
            Types::BOOLEAN => BooleanType::class,
            'date' => DateType::class,
            Types::DATE_IMMUTABLE => DateType::class,
            Types::TIME_IMMUTABLE => TimeType::class,
            'time' => TimeType::class,
            Types::DATETIME_IMMUTABLE => DateTimeType::class,
            Types::DATETIMETZ_IMMUTABLE => DateTimeType::class,
            'datetimetz' => DateTimeType::class,
            'datetime' => DateTimeType::class,
            Types::GUID => UuidType::class,
            Types::JSON => JsonType::class,
            Types::BLOB => StringType::class,
            Types::DECIMAL => NumericStringType::class,
        ];

        static::assertSame($expectedMappings, TypesMap::DBAL_TYPES);
    }

    public function test_default_flow_types_constant_mapping(): void
    {
        $expectedMappings = [
            StringType::class => Types::STRING,
            IntegerType::class => Types::INTEGER,
            FloatType::class => Types::FLOAT,
            NumericStringType::class => Types::DECIMAL,
            BooleanType::class => Types::BOOLEAN,
            DateType::class => Types::DATE_IMMUTABLE,
            TimeType::class => Types::TIME_IMMUTABLE,
            DateTimeType::class => Types::DATETIME_IMMUTABLE,
            UuidType::class => Types::GUID,
            TimeZoneType::class => Types::STRING,
            JsonType::class => Types::JSON,
            XMLType::class => Types::STRING,
            XMLElementType::class => Types::STRING,
            HTMLType::class => Types::STRING,
            HTMLElementType::class => Types::STRING,
            EnumType::class => Types::STRING,
            ListType::class => Types::JSON,
            MapType::class => Types::JSON,
            StructureType::class => Types::JSON,
        ];

        static::assertSame($expectedMappings, TypesMap::FLOW_TYPES);
    }

    public function test_edge_case_with_single_mapping(): void
    {
        $typesMap = new TypesMap([
            StringType::class => Types::TEXT,
        ]);

        $result = $typesMap->toDbalType(StringType::class);

        static::assertSame(Types::TEXT, $result);
    }

    public function test_to_dbal_type_throws_exception_for_unknown_flow_type(): void
    {
        $typesMap = new TypesMap([
            StringType::class => Types::STRING,
        ]);

        $this->expectException(BaseInvalidArgumentException::class);
        $this->expectExceptionMessageIsOrContains('"' . IntegerType::class . '" is not a valid type.');

        $typesMap->toDbalType(IntegerType::class);
    }

    public function test_to_dbal_type_with_custom_mapping(): void
    {
        $typesMap = new TypesMap([
            StringType::class => Types::TEXT,
        ]);

        $result = $typesMap->toDbalType(StringType::class);

        static::assertSame(Types::TEXT, $result);
    }

    public function test_to_dbal_type_with_valid_flow_type(): void
    {
        $typesMap = new TypesMap([]);

        $result = $typesMap->toDbalType(StringType::class);

        static::assertSame(Types::STRING, $result);
    }

    public function test_to_flow_type_throws_exception_for_unknown_dbal_type(): void
    {
        $typesMap = new TypesMap([]);

        $this->expectException(BaseInvalidArgumentException::class);
        $this->expectExceptionMessageIsOrContains('"UnknownType" is not a valid Doctrine DBAL type.');

        $typesMap->toFlowType('UnknownType');
    }

    public function test_to_flow_type_with_extended_dbal_types(): void
    {
        $typesMap = new TypesMap([]);

        $textResult = $typesMap->toFlowType(Types::TEXT);
        $bigIntResult = $typesMap->toFlowType(Types::BIGINT);
        $smallIntResult = $typesMap->toFlowType(Types::SMALLINT);
        $smallFloatResult = $typesMap->toFlowType(Types::SMALLFLOAT);
        $dateImmutableResult = $typesMap->toFlowType(Types::DATE_IMMUTABLE);
        $timeImmutableResult = $typesMap->toFlowType(Types::TIME_IMMUTABLE);
        $dateTimeImmutableResult = $typesMap->toFlowType(Types::DATETIME_IMMUTABLE);
        $dateTimeTzImmutableResult = $typesMap->toFlowType(Types::DATETIMETZ_IMMUTABLE);
        $guidResult = $typesMap->toFlowType(Types::GUID);
        $blobResult = $typesMap->toFlowType(Types::BLOB);
        $decimalResult = $typesMap->toFlowType(Types::DECIMAL);

        static::assertInstanceOf(StringType::class, $textResult);
        static::assertInstanceOf(IntegerType::class, $bigIntResult);
        static::assertInstanceOf(IntegerType::class, $smallIntResult);
        static::assertInstanceOf(FloatType::class, $smallFloatResult);
        static::assertInstanceOf(DateType::class, $dateImmutableResult);
        static::assertInstanceOf(TimeType::class, $timeImmutableResult);
        static::assertInstanceOf(DateTimeType::class, $dateTimeImmutableResult);
        static::assertInstanceOf(DateTimeType::class, $dateTimeTzImmutableResult);
        static::assertInstanceOf(UuidType::class, $guidResult);
        static::assertInstanceOf(StringType::class, $blobResult);
        static::assertInstanceOf(NumericStringType::class, $decimalResult);
    }

    public function test_to_flow_type_with_valid_dbal_type(): void
    {
        $typesMap = new TypesMap([]);

        $result = $typesMap->toFlowType(Types::STRING);

        static::assertInstanceOf(StringType::class, $result);
    }

    public function test_to_flow_type_with_various_dbal_types(): void
    {
        $typesMap = new TypesMap([]);

        $stringResult = $typesMap->toFlowType(Types::STRING);
        $integerResult = $typesMap->toFlowType(Types::INTEGER);
        $floatResult = $typesMap->toFlowType(Types::FLOAT);
        $booleanResult = $typesMap->toFlowType(Types::BOOLEAN);
        $dateResult = $typesMap->toFlowType('date');
        $timeResult = $typesMap->toFlowType('time');
        $dateTimeResult = $typesMap->toFlowType('datetime');
        $jsonResult = $typesMap->toFlowType(Types::JSON);

        static::assertInstanceOf(StringType::class, $stringResult);
        static::assertInstanceOf(IntegerType::class, $integerResult);
        static::assertInstanceOf(FloatType::class, $floatResult);
        static::assertInstanceOf(BooleanType::class, $booleanResult);
        static::assertInstanceOf(DateType::class, $dateResult);
        static::assertInstanceOf(TimeType::class, $timeResult);
        static::assertInstanceOf(DateTimeType::class, $dateTimeResult);
        static::assertInstanceOf(JsonType::class, $jsonResult);
    }

    public function test_type_map_preserves_mapping_order(): void
    {
        $customMap = [
            StringType::class => Types::TEXT,
            IntegerType::class => Types::BIGINT,
        ];

        $typesMap = new TypesMap($customMap);

        static::assertSame(Types::TEXT, $typesMap->toDbalType(StringType::class));
        static::assertSame(Types::BIGINT, $typesMap->toDbalType(IntegerType::class));
    }

    public function test_flow_schema_types_maps_schema_definitions_to_dbal_types(): void
    {
        $types = new TypesMap([])->flowSchemaTypes(schema(int_schema('id'), string_schema('name'), xml_schema('body')));

        static::assertSame(['id' => Types::INTEGER, 'name' => Types::STRING, 'body' => Types::STRING], $types);
    }
}
