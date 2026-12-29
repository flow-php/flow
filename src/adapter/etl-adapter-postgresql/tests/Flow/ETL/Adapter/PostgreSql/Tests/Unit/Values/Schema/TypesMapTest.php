<?php

declare(strict_types=1);

namespace Flow\ETL\Adapter\PostgreSql\Tests\Unit\Values\Schema;

use Flow\ETL\Adapter\PostgreSql\Foundation\Exception\TypeMappingException;
use Flow\ETL\Adapter\PostgreSql\Values\Schema\TypesMap;
use Flow\PostgreSql\QueryBuilder\Schema\ColumnType;
use Flow\Types\Type\Native\StringType;
use PHPUnit\Framework\TestCase;

use function Flow\Types\DSL\type_array;
use function Flow\Types\DSL\type_integer;
use function Flow\Types\DSL\type_json;
use function Flow\Types\DSL\type_numeric_string;
use function Flow\Types\DSL\type_string;
use function Flow\Types\DSL\type_xml;

final class TypesMapTest extends TestCase
{
    public function test_to_column_type_refuses_a_flow_type_without_a_column_type(): void
    {
        $this->expectExceptionObject(TypeMappingException::unsupportedFlowType(type_array()::class));

        new TypesMap()->toColumnType(type_array());
    }

    public function test_to_column_type_maps_numeric_string_to_numeric(): void
    {
        static::assertTrue(
            new TypesMap()
                ->toColumnType(type_numeric_string())
                ->isEqual(ColumnType::numeric()),
        );
    }

    public function test_to_column_type_allows_override(): void
    {
        $map = new TypesMap([
            StringType::class => ColumnType::varchar(255),
        ]);

        static::assertTrue($map->toColumnType(type_string())->isEqual(ColumnType::varchar(255)));
    }

    public function test_to_column_type_maps_integer_to_bigint(): void
    {
        $map = new TypesMap();

        static::assertTrue($map->toColumnType(type_integer())->isEqual(ColumnType::bigint()));
    }

    public function test_to_column_type_maps_json_to_jsonb(): void
    {
        $map = new TypesMap();

        static::assertTrue($map->toColumnType(type_json())->isEqual(ColumnType::jsonb()));
    }

    public function test_to_column_type_maps_xml_to_xml(): void
    {
        $map = new TypesMap();

        static::assertTrue($map->toColumnType(type_xml())->isEqual(ColumnType::xml()));
    }
}
