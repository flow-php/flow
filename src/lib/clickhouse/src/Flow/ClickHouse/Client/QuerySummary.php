<?php

declare(strict_types=1);

namespace Flow\ClickHouse\Client;

final readonly class QuerySummary
{
    public function __construct(
        public ?string $queryId,
        public ?int $readRows,
        public ?int $readBytes,
        public ?int $writtenRows,
        public ?int $writtenBytes,
    ) {}
}
