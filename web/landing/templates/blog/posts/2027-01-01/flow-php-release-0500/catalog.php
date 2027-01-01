<?php

declare(strict_types=1);

namespace App\Database;

use Flow\Bridge\Symfony\ClickHouseBundle\Attribute\AsCatalogProvider;
use Flow\ClickHouse\Schema\Catalog;
use Flow\ClickHouse\Schema\CatalogProvider;

use function Flow\ClickHouse\DSL\{
    clickhouse_catalog, clickhouse_column, clickhouse_database, clickhouse_table, clickhouse_table_options
};

#[AsCatalogProvider]
final readonly class OrdersCatalogProvider implements CatalogProvider
{
    public function get(): Catalog
    {
        return clickhouse_catalog([
            clickhouse_database('analytics', [
                clickhouse_table('orders', [
                    clickhouse_column('id', 'UInt64'),
                    clickhouse_column('customer_id', 'UInt64'),
                    clickhouse_column('status', 'LowCardinality(String)'),
                    clickhouse_column('created_at', 'DateTime'),
                ], clickhouse_table_options(orderBy: ['id'])),
            ]),
        ]);
    }
}
