<?php

declare(strict_types=1);

namespace Flow\ClickHouse\Tests\Unit\Schema;

use Flow\ClickHouse\Exception\SchemaException;
use Flow\ClickHouse\Schema\Catalog;
use Flow\ClickHouse\Tests\Mother\TableMother;
use InvalidArgumentException;
use PHPUnit\Framework\TestCase;

use function Flow\ClickHouse\DSL\clickhouse_catalog;
use function Flow\ClickHouse\DSL\clickhouse_column;
use function Flow\ClickHouse\DSL\clickhouse_database;
use function Flow\ClickHouse\DSL\clickhouse_sql_function;
use function Flow\ClickHouse\DSL\clickhouse_table;

final class CatalogTest extends TestCase
{
    public function test_databases(): void
    {
        $shop = clickhouse_database('shop', [TableMother::small()]);
        $stats = clickhouse_database('stats');
        $catalog = clickhouse_catalog([$shop, $stats]);

        static::assertSame([$shop, $stats], $catalog->all());
        static::assertSame(['shop', 'stats'], $catalog->names());
        static::assertTrue($catalog->has('stats'));
        static::assertFalse($catalog->has('Stats'));
        static::assertSame($stats, $catalog->get('stats'));
    }

    public function test_an_empty_catalog(): void
    {
        $catalog = clickhouse_catalog([]);

        static::assertSame([], $catalog->all());
        static::assertSame([], $catalog->names());
        static::assertSame([], $catalog->functions());
        static::assertSame([], $catalog->unmanaged);
        static::assertEquals($catalog, Catalog::fromArray($catalog->normalize()));
        static::assertEquals($catalog, $catalog->merge(clickhouse_catalog([])));
    }

    public function test_two_databases_of_one_name(): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessageIs(
            'The catalog has two databases named "shop". Put their objects into one database, or join two catalogs with merge().',
        );

        clickhouse_catalog([clickhouse_database('shop', [TableMother::small()]), clickhouse_database('shop')]);
    }

    public function test_two_functions_of_one_name(): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessageIs(
            'The catalog has two functions named "f". Remove one of them, or join two catalogs with merge(), where the second function wins.',
        );

        clickhouse_catalog([], [clickhouse_sql_function('f', 'x -> 1'), clickhouse_sql_function('f', 'x -> 2')]);
    }

    public function test_a_database_that_the_catalog_does_not_have(): void
    {
        $this->expectException(SchemaException::class);
        $this->expectExceptionMessageIs('The catalog has no database "logs". Its databases: shop, stats.');

        clickhouse_catalog([clickhouse_database('shop'), clickhouse_database('stats')])->get('logs');
    }

    public function test_merge_with_an_empty_catalog(): void
    {
        $catalog = clickhouse_catalog([clickhouse_database('shop', [TableMother::small()])], [clickhouse_sql_function(
            'f',
            'x -> x',
        )]);

        static::assertEquals($catalog, $catalog->merge(clickhouse_catalog([])));
        static::assertEquals($catalog, clickhouse_catalog([])->merge($catalog));
    }

    public function test_merge_of_databases_and_tables(): void
    {
        $merged = clickhouse_catalog([
            clickhouse_database('shop', [TableMother::small(), TableMother::full('events')]),
            clickhouse_database('audit'),
        ])->merge(clickhouse_catalog([
            clickhouse_database('shop', [clickhouse_table('orders', [clickhouse_column('name', 'String')])]),
            clickhouse_database('stats', [TableMother::small()]),
        ]));

        static::assertSame(['shop', 'audit', 'stats'], $merged->names());
        static::assertSame(['orders', 'events'], $merged->get('shop')->tableNames());
        static::assertSame(['name'], $merged->get('shop')->table('orders')->columnNames());
        static::assertTrue($merged->get('stats')->hasTable('orders'));
    }

    public function test_merge_of_functions_by_name(): void
    {
        static::assertEquals(
            [
                clickhouse_sql_function('f', 'x -> 2'),
                clickhouse_sql_function('g', 'x -> x'),
                clickhouse_sql_function('h', 'x -> x'),
            ],
            clickhouse_catalog([], [clickhouse_sql_function('f', 'x -> 1'), clickhouse_sql_function('g', 'x -> x')])
                ->merge(clickhouse_catalog([], [
                    clickhouse_sql_function('f', 'x -> 2'),
                    clickhouse_sql_function('h', 'x -> x'),
                ]))
                ->functions(),
        );
    }

    public function test_merge_joins_the_unmanaged_names_without_doubles(): void
    {
        static::assertSame(
            ['shop.rates', 'shop.remote', 'stats.rates'],
            new Catalog([], unmanaged: ['shop.rates', 'shop.remote'])->merge(
                new Catalog([], unmanaged: ['shop.rates', 'stats.rates']),
            )->unmanaged,
        );
    }

    public function test_normalize(): void
    {
        $database = clickhouse_database('shop', [TableMother::full()]);
        $function = clickhouse_sql_function('f', 'x -> x');
        $catalog = new Catalog([$database], [$function], ['shop.rates']);

        static::assertSame(
            [
                'databases' => [$database->normalize()],
                'functions' => [$function->normalize()],
                'unmanaged' => ['shop.rates'],
            ],
            $catalog->normalize(),
        );
        static::assertEquals($catalog, Catalog::fromArray($catalog->normalize()));
        static::assertEquals(clickhouse_catalog([]), Catalog::fromArray(['databases' => []]));
    }
}
