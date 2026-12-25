<?php

declare(strict_types=1);

namespace Flow\ClickHouse\Schema\Diff;

final readonly class CatalogDiff
{
    /**
     * @param list<string> $statements
     */
    public function __construct(
        private array $statements,
    ) {}

    /**
     * @return list<string>
     */
    public function generate(): array
    {
        return $this->statements;
    }

    public function isEmpty(): bool
    {
        return $this->statements === [];
    }
}
