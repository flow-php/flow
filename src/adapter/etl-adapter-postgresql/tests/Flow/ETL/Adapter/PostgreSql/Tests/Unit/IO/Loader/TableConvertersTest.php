<?php

declare(strict_types=1);

namespace Flow\ETL\Adapter\PostgreSql\Tests\Unit\IO\Loader;

use Flow\ETL\Adapter\PostgreSql\Foundation\Exception\TypeMappingException;
use Flow\ETL\Adapter\PostgreSql\IO\Loader\TableConverters;
use Flow\PostgreSql\Client\Exception\ValueConversionException;
use Flow\PostgreSql\Client\Types\ValueConverters;
use PHPUnit\Framework\TestCase;
use stdClass;

final class TableConvertersTest extends TestCase
{
    public function test_a_column_that_the_table_does_not_have_uses_the_text_converter(): void
    {
        $registry = ValueConverters::create();
        $converters = new TableConverters([], $registry);

        static::assertSame($registry->forTypeName('text'), $converters->forColumn('id'));
        static::assertSame('1', $converters->toDatabase('id', 1));
        static::assertSame('{"a":"1"}', $converters->toDatabase('meta', ['a' => '1']));
    }

    public function test_a_column_uses_the_converter_of_its_table_column(): void
    {
        $registry = ValueConverters::create();
        $converters = new TableConverters(['tags' => 'hstore'], $registry);

        static::assertSame($registry->forTypeName('hstore'), $converters->forColumn('tags'));
        static::assertSame('"a"=>"1"', $converters->toDatabase('tags', ['a' => '1']));
    }

    public function test_a_column_that_the_table_does_not_have_is_of_type_text(): void
    {
        $converters = new TableConverters(['tags' => 'hstore'], ValueConverters::create());

        static::assertSame('hstore', $converters->typeName('tags'));
        static::assertSame('text', $converters->typeName('payload'));
    }

    public function test_null_stays_null(): void
    {
        $converters = new TableConverters(['tags' => 'hstore'], ValueConverters::create());

        static::assertNull($converters->toDatabase('tags', null));
        static::assertNull($converters->toDatabase('payload', null));
    }

    public function test_a_refused_value_names_the_column_and_its_type(): void
    {
        $converters = new TableConverters(['flag' => 'int4'], ValueConverters::create());

        try {
            $converters->toDatabase('flag', [1]);
            static::fail('an integer column must refuse an array');
        } catch (TypeMappingException $e) {
            static::assertSame(
                'Cannot write column "flag" of PostgreSQL type "int4": the value is a PHP array. Cast the column to a string in the format of "int4" before the loader, or register a converter for "int4".',
                $e->getMessage(),
            );
            static::assertInstanceOf(ValueConversionException::class, $e->getPrevious());
        }
    }

    public function test_a_refused_value_of_a_column_that_the_table_does_not_have_names_the_type_text(): void
    {
        $value = new stdClass();

        $this->expectExceptionObject(TypeMappingException::refusedValue(
            'payload',
            'text',
            $value,
            ValueConversionException::cannotConvert($value, 'string'),
        ));

        new TableConverters([], ValueConverters::create())->toDatabase('payload', $value);
    }
}
