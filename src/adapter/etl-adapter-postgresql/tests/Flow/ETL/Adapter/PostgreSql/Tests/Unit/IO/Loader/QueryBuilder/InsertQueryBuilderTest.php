<?php

declare(strict_types=1);

namespace Flow\ETL\Adapter\PostgreSql\Tests\Unit\IO\Loader\QueryBuilder;

use Flow\ETL\Adapter\PostgreSql\IO\Loader\ColumnConverters;
use Flow\ETL\Adapter\PostgreSql\IO\Loader\LoaderOptions\InsertOptions;
use Flow\ETL\Adapter\PostgreSql\IO\Loader\QueryBuilder\InsertQueryBuilder;
use Flow\ETL\Adapter\PostgreSql\Values\Schema\TypesMap;
use Flow\ETL\Foundation\Exception\InvalidArgumentException;
use Flow\PostgreSql\Client\Types\Converter\HstoreConverter;
use Flow\PostgreSql\Client\Types\ValueConverters;
use PHPUnit\Framework\TestCase;

use function Flow\ETL\DSL\bool_schema;
use function Flow\ETL\DSL\int_schema;
use function Flow\ETL\DSL\map_schema;
use function Flow\ETL\DSL\schema;
use function Flow\ETL\DSL\str_schema;
use function Flow\Types\DSL\type_map;
use function Flow\Types\DSL\type_string;

final class InsertQueryBuilderTest extends TestCase
{
    public function test_build_converts_each_value_with_its_columns_converter(): void
    {
        [$_query, $params] = new InsertQueryBuilder('users')->build(
            ['id' => [1, 2], 'name' => ['Alice', 'Bob'], 'active' => [true, false]],
            2,
            schema(int_schema('id'), str_schema('name'), bool_schema('active')),
            new ColumnConverters([], ValueConverters::create(), new TypesMap()),
        );

        static::assertSame(['1', 'Alice', 't', '2', 'Bob', 'f'], $params->values);
    }

    public function test_a_given_column_converter_wins_over_the_flow_type_of_its_column(): void
    {
        [$_query, $params] = new InsertQueryBuilder('items')->build(
            ['tags' => [['a' => '1'], null], 'meta' => [['b' => '2'], ['c' => '3']]],
            2,
            schema(
                map_schema('tags', type_map(type_string(), type_string()), nullable: true),
                map_schema('meta', type_map(type_string(), type_string())),
            ),
            new ColumnConverters(['tags' => new HstoreConverter()], ValueConverters::create(), new TypesMap()),
        );

        static::assertSame(['"a"=>"1"', '{"b":"2"}', null, '{"c":"3"}'], $params->values);
    }

    public function test_build_simple_insert(): void
    {
        [$query, $params] = new InsertQueryBuilder('users')->build(
            ['id' => [1, 2], 'name' => ['Alice', 'Bob']],
            2,
            schema(int_schema('id'), str_schema('name')),
            new ColumnConverters([], ValueConverters::create(), new TypesMap()),
        );

        static::assertStringContainsString('INSERT INTO "users"', $query->toSql());
        static::assertStringContainsString('("id", "name")', $query->toSql());
        static::assertStringContainsString('($1, $2), ($3, $4)', $query->toSql());
        static::assertCount(4, $params->values);
    }

    public function test_build_with_null_values(): void
    {
        [$_query, $params] = new InsertQueryBuilder('users')->build(
            ['id' => [1], 'name' => [null]],
            1,
            schema(int_schema('id'), str_schema('name', nullable: true)),
            new ColumnConverters([], ValueConverters::create(), new TypesMap()),
        );

        static::assertSame(['1', null], $params->values);
    }

    public function test_build_with_skip_conflicts(): void
    {
        [$query, $_params] = new InsertQueryBuilder('users')->build(
            ['id' => [1], 'name' => ['Alice']],
            1,
            schema(int_schema('id'), str_schema('name')),
            new ColumnConverters([], ValueConverters::create(), new TypesMap()),
            InsertOptions::skipConflicts(),
        );

        static::assertStringContainsString('ON CONFLICT DO NOTHING', $query->toSql());
    }

    public function test_build_with_upsert_on_columns(): void
    {
        [$query, $_params] = new InsertQueryBuilder('users')->build(
            ['id' => [1], 'name' => ['Alice']],
            1,
            schema(int_schema('id'), str_schema('name')),
            new ColumnConverters([], ValueConverters::create(), new TypesMap()),
            InsertOptions::upsertOnColumns(['id']),
        );

        $sql = $query->toSql();
        static::assertStringContainsString('ON CONFLICT ("id")', $sql);
        static::assertStringContainsString('DO UPDATE SET', $sql);
    }

    public function test_build_with_upsert_on_constraint(): void
    {
        [$query, $_params] = new InsertQueryBuilder('users')->build(
            ['id' => [1], 'name' => ['Alice']],
            1,
            schema(int_schema('id'), str_schema('name')),
            new ColumnConverters([], ValueConverters::create(), new TypesMap()),
            InsertOptions::upsertOnConstraint('users_pkey'),
        );

        $sql = $query->toSql();
        static::assertStringContainsString('ON CONSTRAINT "users_pkey"', $sql);
        static::assertStringContainsString('DO UPDATE SET', $sql);
    }

    public function test_build_refuses_a_column_of_another_length(): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessageIsOrContains('Column "name" holds 1 values, the insert 2 rows');

        new InsertQueryBuilder('users')->build(
            ['id' => [1, 2], 'name' => ['Alice']],
            2,
            schema(int_schema('id'), str_schema('name')),
            new ColumnConverters([], ValueConverters::create(), new TypesMap()),
        );
    }
}
