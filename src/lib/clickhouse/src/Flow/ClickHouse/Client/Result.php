<?php

declare(strict_types=1);

namespace Flow\ClickHouse\Client;

use Generator;

final readonly class Result
{
    /**
     * @param list<array{name: string, type: string}> $columns
     * @param Generator<int, array<string, mixed>> $rows
     */
    public function __construct(
        public array $columns,
        public Generator $rows,
        public ?string $queryId = null,
    ) {}
}
