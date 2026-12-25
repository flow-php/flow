<?php

declare(strict_types=1);

namespace Flow\ClickHouse\Schema;

interface CatalogProvider
{
    public function get(): Catalog;
}
