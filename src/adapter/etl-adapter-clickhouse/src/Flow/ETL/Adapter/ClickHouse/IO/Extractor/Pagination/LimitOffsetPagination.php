<?php

declare(strict_types=1);

namespace Flow\ETL\Adapter\ClickHouse\IO\Extractor\Pagination;

final readonly class LimitOffsetPagination implements Pagination
{
    public function __construct(
        private KeySet $orderBy,
    ) {}

    public function keySet(): KeySet
    {
        return $this->orderBy;
    }

    public function nullKeysStatement(string $subquery, array $columns): ?string
    {
        return null;
    }

    public function pageParameters(array $columns, int $limit, int $offset, ?KeySetPage $previous): array
    {
        return ['flow_limit' => $limit, 'flow_offset' => $offset];
    }

    public function pageStatement(string $subquery, array $columns, ?KeySetPage $previous): string
    {
        return (
            'SELECT * FROM '
            . $subquery
            . ' ORDER BY '
            . $this->orderBy->orderBy()
            . ' LIMIT {flow_limit:UInt64} OFFSET {flow_offset:UInt64}'
        );
    }
}
