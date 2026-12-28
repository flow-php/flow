<?php

declare(strict_types=1);

namespace Flow\ETL\Adapter\PostgreSql\Tests\Unit\IO\Loader\QueryBuilder;

use Flow\ETL\Adapter\PostgreSql\IO\Loader\ColumnConverters;
use Flow\ETL\Adapter\PostgreSql\IO\Loader\LoaderOptions\DeleteOptions;
use Flow\ETL\Adapter\PostgreSql\IO\Loader\QueryBuilder\DeleteQueryBuilder;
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

final class DeleteQueryBuilderTest extends TestCase
{
    public function test_build_converts_each_value_with_its_columns_converter(): void
    {
        $builder = new DeleteQueryBuilder('users');

        [$_query, $params] = $builder->build(
            ['id' => 1],
            schema(int_schema('id')),
            new ColumnConverters([], ValueConverters::create(), new TypesMap()),
            new DeleteOptions(['id']),
        );

        static::assertSame(['1'], $params->values);
    }

    public function test_a_given_column_converter_gives_the_text_of_its_column(): void
    {
        [$_query, $params] = new DeleteQueryBuilder('items')->build(
            ['tags' => ['a' => '1'], 'empty' => null, 'id' => 1],
            schema(
                map_schema('tags', type_map(type_string(), type_string())),
                map_schema('empty', type_map(type_string(), type_string()), nullable: true),
                int_schema('id'),
            ),
            new ColumnConverters(
                ['tags' => new HstoreConverter(), 'empty' => new HstoreConverter()],
                ValueConverters::create(),
                new TypesMap(),
            ),
            new DeleteOptions(['tags', 'empty', 'id']),
        );

        static::assertSame(['"a"=>"1"', null, '1'], $params->values);
    }

    public function test_build_simple_delete(): void
    {
        $builder = new DeleteQueryBuilder('users');

        [$query, $params] = $builder->build(
            ['id' => 1],
            schema(int_schema('id')),
            new ColumnConverters([], ValueConverters::create(), new TypesMap()),
            new DeleteOptions(['id']),
        );

        $sql = $query->toSql();
        static::assertStringContainsString('DELETE FROM users', $sql);
        static::assertStringContainsString('WHERE id = $1', $sql);
        static::assertCount(1, $params->values);
    }

    public function test_build_throws_when_no_primary_keys(): void
    {
        $builder = new DeleteQueryBuilder('users');

        $this->expectException(RuntimeException::class);
        $this->expectExceptionMessageIsOrContains('Primary keys must be specified for DELETE operation');

        $builder->build(
            ['id' => 1],
            schema(int_schema('id')),
            new ColumnConverters([], ValueConverters::create(), new TypesMap()),
            new DeleteOptions([]),
        );
    }

    public function test_build_throws_when_primary_key_not_in_row(): void
    {
        $builder = new DeleteQueryBuilder('users');

        $this->expectException(RuntimeException::class);
        $this->expectExceptionMessageIsOrContains('Primary key "id" not found in row');

        $builder->build(
            ['name' => 'Alice'],
            schema(str_schema('name')),
            new ColumnConverters([], ValueConverters::create(), new TypesMap()),
            new DeleteOptions(['id']),
        );
    }

    public function test_build_with_multiple_primary_keys(): void
    {
        $builder = new DeleteQueryBuilder('order_items');

        [$query, $params] = $builder->build(
            ['order_id' => 1, 'product_id' => 2],
            schema(int_schema('order_id'), int_schema('product_id')),
            new ColumnConverters([], ValueConverters::create(), new TypesMap()),
            new DeleteOptions(['order_id', 'product_id']),
        );

        $sql = $query->toSql();
        static::assertStringContainsString('DELETE FROM order_items', $sql);
        static::assertStringContainsString('order_id = $1', $sql);
        static::assertStringContainsString('product_id = $2', $sql);
        static::assertCount(2, $params->values);
    }
}
