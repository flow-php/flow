<?php

declare(strict_types=1);

namespace Flow\ETL\Adapter\PostgreSql\Tests\Unit\IO\Loader;

use Flow\ETL\Adapter\PostgreSql\Foundation\Exception\TypeMappingException;
use Flow\ETL\Adapter\PostgreSql\IO\Loader\TableConverters;
use Flow\ETL\Adapter\PostgreSql\Values\Schema\TypesMap;
use Flow\PostgreSql\Client\Types\Converter\HstoreCodec;
use Flow\PostgreSql\Client\Types\Converter\JsonConverter;
use Flow\PostgreSql\Client\Types\ValueConverters;
use PHPUnit\Framework\TestCase;

use function Flow\Types\DSL\type_array;
use function Flow\Types\DSL\type_integer;
use function Flow\Types\DSL\type_map;
use function Flow\Types\DSL\type_string;

final class TableConvertersTest extends TestCase
{
    public function test_a_column_without_a_table_converter_uses_the_converter_of_its_flow_type(): void
    {
        $converters = new TableConverters([], ValueConverters::create(), new TypesMap());

        static::assertSame('1', $converters->toDatabase('id', type_integer(), 1));
        static::assertSame('{"a":"1"}', $converters->toDatabase('meta', type_map(type_string(), type_string()), [
            'a' => '1',
        ]));
    }

    public function test_the_converter_of_a_table_column_wins_over_the_converter_of_its_flow_type(): void
    {
        $converters = new TableConverters(['tags' => new HstoreCodec()], ValueConverters::create(), new TypesMap());

        static::assertSame('"a"=>"1"', $converters->toDatabase('tags', type_map(type_string(), type_string()), [
            'a' => '1',
        ]));
    }

    public function test_null_stays_null_also_for_a_flow_type_without_a_value_type(): void
    {
        $converters = new TableConverters(['tags' => new HstoreCodec()], ValueConverters::create(), new TypesMap());

        static::assertNull($converters->toDatabase('tags', type_map(type_string(), type_string()), null));
        static::assertNull($converters->toDatabase('payload', type_array(), null));
    }

    public function test_a_value_of_a_flow_type_without_a_value_type_is_refused(): void
    {
        $this->expectExceptionObject(TypeMappingException::unmappedColumn('payload', type_array()::class));

        new TableConverters([], ValueConverters::create(), new TypesMap())->toDatabase('payload', type_array(), ['a']);
    }

    public function test_for_column_gives_the_converter_of_a_table_column_before_the_converter_of_the_flow_type(): void
    {
        $hstore = new HstoreCodec();
        $converters = new TableConverters(['tags' => $hstore], ValueConverters::create(), new TypesMap());

        static::assertSame($hstore, $converters->forColumn('tags', type_map(type_string(), type_string())));
        static::assertInstanceOf(JsonConverter::class, $converters->forColumn('meta', type_map(
            type_string(),
            type_string(),
        )));
    }

    public function test_for_column_refuses_a_flow_type_without_a_value_type(): void
    {
        $this->expectExceptionObject(TypeMappingException::unmappedColumn('payload', type_array()::class));

        new TableConverters([], ValueConverters::create(), new TypesMap())->forColumn('payload', type_array());
    }
}
