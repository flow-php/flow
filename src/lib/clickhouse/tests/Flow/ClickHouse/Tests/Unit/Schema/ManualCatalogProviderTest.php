<?php

declare(strict_types=1);

namespace Flow\ClickHouse\Tests\Unit\Schema;

use PHPUnit\Framework\TestCase;

use function Flow\ClickHouse\DSL\clickhouse_catalog;
use function Flow\ClickHouse\DSL\clickhouse_database;
use function Flow\ClickHouse\DSL\clickhouse_manual_catalog_provider;

final class ManualCatalogProviderTest extends TestCase
{
    public function test_it_gives_its_catalog(): void
    {
        $catalog = clickhouse_catalog([clickhouse_database('shop')]);

        static::assertSame($catalog, clickhouse_manual_catalog_provider($catalog)->get());
    }
}
