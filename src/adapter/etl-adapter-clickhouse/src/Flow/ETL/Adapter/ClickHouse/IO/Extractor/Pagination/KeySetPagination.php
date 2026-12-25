<?php

declare(strict_types=1);

namespace Flow\ETL\Adapter\ClickHouse\IO\Extractor\Pagination;

final readonly class KeySetPagination implements Pagination
{
    public function __construct(
        private KeySet $keySet,
    ) {}

    public function keySet(): KeySet
    {
        return $this->keySet;
    }

    public function nullKeysStatement(string $subquery, array $columns): ?string
    {
        $nulls = $this->keySet->nullCondition($columns);

        return $nulls === null ? null : "SELECT 1 FROM {$subquery} WHERE {$nulls} LIMIT 1";
    }

    public function pageParameters(array $columns, int $limit, int $offset, ?KeySetPage $previous): array
    {
        return [
            'flow_limit' => $limit,
            ...(
                $previous?->cursor === null
                    ? []
                    : $this->keySet->parameters($previous->cursor, $this->keySet->placeholderTypes($columns))
            ),
        ];
    }

    public function pageStatement(string $subquery, array $columns, ?KeySetPage $previous): string
    {
        $end = " ORDER BY {$this->keySet->orderBy()} LIMIT {flow_limit:UInt64}";

        return $previous?->cursor === null
            ? "SELECT * FROM {$subquery}{$end}"
            : "SELECT * FROM {$subquery} WHERE "
            . $this->keySet->condition($this->keySet->placeholderTypes($columns))
            . $end;
    }
}
