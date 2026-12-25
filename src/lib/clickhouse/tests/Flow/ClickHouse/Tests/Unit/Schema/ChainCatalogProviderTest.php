<?php

declare(strict_types=1);

namespace Flow\ClickHouse\Tests\Unit\Schema;

use PHPUnit\Framework\TestCase;

use function Flow\ClickHouse\DSL\clickhouse_catalog;
use function Flow\ClickHouse\DSL\clickhouse_chain_catalog_provider;
use function Flow\ClickHouse\DSL\clickhouse_database;
use function Flow\ClickHouse\DSL\clickhouse_manual_catalog_provider;
use function Flow\ClickHouse\DSL\clickhouse_view;

final class ChainCatalogProviderTest extends TestCase
{
    public function test_it_merges_the_catalogs_and_the_last_one_wins(): void
    {
        $catalog = clickhouse_chain_catalog_provider(
            clickhouse_manual_catalog_provider(clickhouse_catalog([
                clickhouse_database('shop', views: [clickhouse_view('v', 'SELECT 1')]),
            ])),
            clickhouse_manual_catalog_provider(clickhouse_catalog([
                clickhouse_database('stats'),
                clickhouse_database('shop', views: [clickhouse_view('v', 'SELECT 2')]),
            ])),
        )->get();

        static::assertSame(['shop', 'stats'], $catalog->names());
        static::assertSame('SELECT 2', $catalog->get('shop')->views[0]->definition);
    }

    public function test_without_providers(): void
    {
        static::assertSame([], clickhouse_chain_catalog_provider()->get()->all());
    }
}
