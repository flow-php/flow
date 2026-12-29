<?php

declare(strict_types=1);

namespace Flow\ETL\Adapter\PostgreSql\Tests\Unit\IO\Loader\QueryBuilder;

use Flow\ETL\Adapter\PostgreSql\Foundation\Exception\TypeMappingException;
use Flow\ETL\Adapter\PostgreSql\IO\Loader\LoaderOptions\InsertOptions;
use Flow\ETL\Adapter\PostgreSql\IO\Loader\QueryBuilder\InsertQueryBuilder;
use Flow\ETL\Adapter\PostgreSql\IO\Loader\TableConverters;
use Flow\ETL\Foundation\Exception\InvalidArgumentException;
use Flow\PostgreSql\Client\Exception\ValueConversionException;
use Flow\PostgreSql\Client\Types\ValueConverters;
use PHPUnit\Framework\TestCase;

final class InsertQueryBuilderTest extends TestCase
{
    public function test_build_converts_each_value_with_its_columns_converter(): void
    {
        [$_query, $params] = new InsertQueryBuilder('users')->build(
            ['id' => [1, 2], 'name' => ['Alice', 'Bob'], 'active' => [true, false]],
            2,
            new TableConverters([], ValueConverters::create()),
        );

        static::assertSame(['1', 'Alice', 't', '2', 'Bob', 'f'], $params->values);
    }

    public function test_a_given_column_converter_gives_the_text_of_its_column(): void
    {
        [$_query, $params] = new InsertQueryBuilder('items')->build(
            ['tags' => [['a' => '1'], null], 'meta' => [['b' => '2'], ['c' => '3']]],
            2,
            new TableConverters(['tags' => 'hstore'], ValueConverters::create()),
        );

        static::assertSame(['"a"=>"1"', '{"b":"2"}', null, '{"c":"3"}'], $params->values);
    }

    public function test_build_simple_insert(): void
    {
        [$query, $params] = new InsertQueryBuilder('users')->build(
            ['id' => [1, 2], 'name' => ['Alice', 'Bob']],
            2,
            new TableConverters([], ValueConverters::create()),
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
            new TableConverters([], ValueConverters::create()),
        );

        static::assertSame(['1', null], $params->values);
    }

    public function test_build_with_skip_conflicts(): void
    {
        [$query, $_params] = new InsertQueryBuilder('users')->build(
            ['id' => [1], 'name' => ['Alice']],
            1,
            new TableConverters([], ValueConverters::create()),
            InsertOptions::skipConflicts(),
        );

        static::assertStringContainsString('ON CONFLICT DO NOTHING', $query->toSql());
    }

    public function test_build_with_upsert_on_columns(): void
    {
        [$query, $_params] = new InsertQueryBuilder('users')->build(
            ['id' => [1], 'name' => ['Alice']],
            1,
            new TableConverters([], ValueConverters::create()),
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
            new TableConverters([], ValueConverters::create()),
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
            new TableConverters([], ValueConverters::create()),
        );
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

        new InsertQueryBuilder('items')->build(['id' => [1, 2], 'flag' => [null, [1]]], 2, $converters);
    }
}
