<?php

declare(strict_types=1);

namespace Flow\Bridge\Symfony\ClickHouseBundle\Tests\Fixtures;

use Flow\Bridge\Symfony\ClickHouseBundle\Attribute\AsCatalogProvider;
use Flow\ClickHouse\Schema\Catalog;
use Flow\ClickHouse\Schema\CatalogProvider;

use function Flow\ClickHouse\DSL\clickhouse_catalog;
use function Flow\ClickHouse\DSL\clickhouse_database;

#[AsCatalogProvider]
final readonly class AttributeTestCatalogProvider implements CatalogProvider
{
    public function get(): Catalog
    {
        return clickhouse_catalog([clickhouse_database('attribute')]);
    }
}
