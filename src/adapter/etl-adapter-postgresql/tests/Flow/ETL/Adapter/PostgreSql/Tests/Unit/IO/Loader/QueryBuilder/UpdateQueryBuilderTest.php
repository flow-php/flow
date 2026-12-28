<?php

declare(strict_types=1);

namespace Flow\ETL\Adapter\PostgreSql\Tests\Unit\IO\Loader\QueryBuilder;

use Flow\ETL\Adapter\PostgreSql\IO\Loader\ColumnConverters;
use Flow\ETL\Adapter\PostgreSql\IO\Loader\LoaderOptions\UpdateOptions;
use Flow\ETL\Adapter\PostgreSql\IO\Loader\QueryBuilder\UpdateQueryBuilder;
use Flow\ETL\Adapter\PostgreSql\Values\Schema\TypesMap;
use Flow\ETL\Foundation\Exception\RuntimeException;
use Flow\PostgreSql\Client\Types\Converter\HstoreConverter;
use Flow\PostgreSql\Client\Types\ValueConverters;
use PHPUnit\Framework\TestCase;

use function Flow\ETL\DSL\int_schema;
use function Flow\ETL\DSL\map_schema;
use function Flow\ETL\DSL\schema;
use function Flow\ETL\DSL\str_schema;
use function Flow\Types\DSL\type_map;
use function Flow\Types\DSL\type_string;

final class UpdateQueryBuilderTest extends TestCase
{
    public function test_build_returns_null_when_no_columns_to_update(): void
    {
        $builder = new UpdateQueryBuilder('users');

        [$query, $params] = $builder->build(
            ['id' => 1],
            schema(int_schema('id')),
            new ColumnConverters([], ValueConverters::create(), new TypesMap()),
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
            schema(int_schema('id'), str_schema('name')),
            new ColumnConverters([], ValueConverters::create(), new TypesMap()),
            new UpdateOptions(['id']),
        );

        static::assertSame(['Alice', '1'], $params->values);
    }

    public function test_a_given_column_converter_gives_the_text_of_its_column(): void
    {
        [$_query, $params] = new UpdateQueryBuilder('items')->build(
            ['key' => ['k' => '1'], 'tags' => ['a' => '1'], 'empty' => null, 'name' => 'x'],
            schema(
                map_schema('key', type_map(type_string(), type_string())),
                map_schema('tags', type_map(type_string(), type_string())),
                map_schema('empty', type_map(type_string(), type_string()), nullable: true),
                str_schema('name'),
            ),
            new ColumnConverters(
                ['key' => new HstoreConverter(), 'tags' => new HstoreConverter(), 'empty' => new HstoreConverter()],
                ValueConverters::create(),
                new TypesMap(),
            ),
            new UpdateOptions(['key']),
        );

        static::assertSame(['"a"=>"1"', null, 'x', '"k"=>"1"'], $params->values);
    }

    public function test_build_simple_update(): void
    {
        $builder = new UpdateQueryBuilder('users');

        [$query, $params] = $builder->build(
            ['id' => 1, 'name' => 'Alice'],
            schema(int_schema('id'), str_schema('name')),
            new ColumnConverters([], ValueConverters::create(), new TypesMap()),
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
            schema(int_schema('id'), str_schema('name')),
            new ColumnConverters([], ValueConverters::create(), new TypesMap()),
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
            schema(str_schema('name')),
            new ColumnConverters([], ValueConverters::create(), new TypesMap()),
            new UpdateOptions(['id']),
        );
    }

    public function test_build_with_multiple_primary_keys(): void
    {
        $builder = new UpdateQueryBuilder('order_items');

        [$query, $params] = $builder->build(
            ['order_id' => 1, 'product_id' => 2, 'quantity' => 5],
            schema(int_schema('order_id'), int_schema('product_id'), int_schema('quantity')),
            new ColumnConverters([], ValueConverters::create(), new TypesMap()),
            new UpdateOptions(['order_id', 'product_id']),
        );

        static::assertNotNull($query);
        $sql = $query->toSql();
        static::assertStringContainsString('SET quantity = $1', $sql);
        static::assertStringContainsString('order_id = $2', $sql);
        static::assertStringContainsString('product_id = $3', $sql);
        static::assertCount(3, $params->values);
    }
}
