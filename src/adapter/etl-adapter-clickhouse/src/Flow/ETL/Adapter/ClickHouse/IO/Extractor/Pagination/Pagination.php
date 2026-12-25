<?php

declare(strict_types=1);

namespace Flow\ETL\Adapter\ClickHouse\IO\Extractor\Pagination;

use Flow\ETL\Foundation\Exception\InvalidArgumentException;

interface Pagination
{
    public function keySet(): KeySet;

    /**
     * @param list<array{name: string, type: string}> $columns
     *
     * @return null|string null when this pagination sends no query for NULL keys
     */
    public function nullKeysStatement(string $subquery, array $columns): ?string;

    /**
     * @param list<array{name: string, type: string}> $columns
     * @param int<0, max> $offset
     *
     * @throws InvalidArgumentException
     *
     * @return array<string, bool|float|int|string>
     */
    public function pageParameters(array $columns, int $limit, int $offset, ?KeySetPage $previous): array;

    /**
     * @param list<array{name: string, type: string}> $columns
     *
     * @throws InvalidArgumentException
     */
    public function pageStatement(string $subquery, array $columns, ?KeySetPage $previous): string;
}
