<?php

declare(strict_types=1);

namespace Flow\ETL\Adapter\ClickHouse\IO\Extractor\Pagination;

final readonly class Key
{
    public function __construct(
        public string $column,
        public Order $order,
    ) {}
}
