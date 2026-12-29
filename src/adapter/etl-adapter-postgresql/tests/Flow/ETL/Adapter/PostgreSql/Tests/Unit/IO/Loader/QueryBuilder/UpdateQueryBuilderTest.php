<?php

declare(strict_types=1);

namespace Flow\ETL\Adapter\PostgreSql\Tests\Unit\IO\Loader\QueryBuilder;

use Flow\ETL\Adapter\PostgreSql\Foundation\Exception\TypeMappingException;
use Flow\ETL\Adapter\PostgreSql\IO\Loader\LoaderOptions\UpdateOptions;
use Flow\ETL\Adapter\PostgreSql\IO\Loader\QueryBuilder\UpdateQueryBuilder;
use Flow\ETL\Adapter\PostgreSql\IO\Loader\TableConverters;
use Flow\ETL\Foundation\Exception\RuntimeException;
use Flow\PostgreSql\Client\Exception\ValueConversionException;
use Flow\PostgreSql\Client\Types\ValueConverters;
use PHPUnit\Framework\TestCase;

final class UpdateQueryBuilderTest extends TestCase
{
    public function test_build_returns_null_when_no_columns_to_update(): void
    {
        $builder = new UpdateQueryBuilder('users');

        [$query, $params] = $builder->build(
            ['id' => 1],
            new TableConverters([], ValueConverters::create()),
            new UpdateOptions(['id']),
        );

        static::assertNull($query);
        static::assertSame([], $params->values);
    }

    public function test_build_converts_each_value_with_its_columns_converter(): void
    {
        $builder = new UpdateQueryBuilder('users');

        [$_query, $params] = $builder->build(
            ['id' => 1, 'name' => 'Alice'],
            new TableConverters([], ValueConverters::create()),
            new UpdateOptions(['id']),
        );

        static::assertSame(['Alice', '1'], $params->values);
    }

    public function test_a_given_column_converter_gives_the_text_of_its_column(): void
    {
        [$_query, $params] = new UpdateQueryBuilder('items')->build(
            ['key' => ['k' => '1'], 'tags' => ['a' => '1'], 'empty' => null, 'name' => 'x'],
            new TableConverters([
                'key' => 'hstore',
                'tags' => 'hstore',
                'empty' => 'hstore',
            ], ValueConverters::create()),
            new UpdateOptions(['key']),
        );

        static::assertSame(['"a"=>"1"', null, 'x', '"k"=>"1"'], $params->values);
    }

    public function test_build_simple_update(): void
    {
        $builder = new UpdateQueryBuilder('users');

        [$query, $params] = $builder->build(
            ['id' => 1, 'name' => 'Alice'],
            new TableConverters([], ValueConverters::create()),
            new UpdateOptions(['id']),
        );

        static::assertNotNull($query);
        $sql = $query->toSql();
        static::assertStringContainsString('UPDATE users', $sql);
        static::assertStringContainsString('SET name = $1', $sql);
        static::assertStringContainsString('WHERE id = $2', $sql);
        static::assertCount(2, $params->values);
    }

    public function test_build_throws_when_no_primary_keys(): void
    {
        $builder = new UpdateQueryBuilder('users');

        $this->expectException(RuntimeException::class);
        $this->expectExceptionMessageIsOrContains('Primary keys must be specified for UPDATE operation');

        $builder->build(
            ['id' => 1, 'name' => 'Alice'],
            new TableConverters([], ValueConverters::create()),
            new UpdateOptions([]),
        );
    }

    public function test_build_throws_when_primary_key_not_in_row(): void
    {
        $builder = new UpdateQueryBuilder('users');

        $this->expectException(RuntimeException::class);
        $this->expectExceptionMessageIsOrContains('Primary key "id" not found in row');

        $builder->build(
            ['name' => 'Alice'],
            new TableConverters([], ValueConverters::create()),
            new UpdateOptions(['id']),
        );
    }

    public function test_build_with_multiple_primary_keys(): void
    {
        $builder = new UpdateQueryBuilder('order_items');

        [$query, $params] = $builder->build(
            ['order_id' => 1, 'product_id' => 2, 'quantity' => 5],
            new TableConverters([], ValueConverters::create()),
            new UpdateOptions(['order_id', 'product_id']),
        );

        static::assertNotNull($query);
        $sql = $query->toSql();
        static::assertStringContainsString('SET quantity = $1', $sql);
        static::assertStringContainsString('order_id = $2', $sql);
        static::assertStringContainsString('product_id = $3', $sql);
        static::assertCount(3, $params->values);
    }

    public function test_build_names_the_column_of_a_refused_value(): void
    {
        $converters = new TableConverters(['id' => 'int4', 'flag' => 'int4'], ValueConverters::create());

        $this->expectExceptionObject(TypeMappingException::refusedValue(
            'flag',
            'int4',
            [1],
            ValueConversionException::cannotConvert([1], 'integer'),
        ));

        new UpdateQueryBuilder('items')->build(['id' => 1, 'flag' => [1]], $converters, new UpdateOptions(['id']));
    }
}
