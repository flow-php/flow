<?php

declare(strict_types=1);

namespace Flow\ClickHouse\Schema\Diff;

final readonly class NoRenameStrategy implements RenameStrategy
{
    public function allowsRenames(): bool
    {
        return false;
    }

    public function resolve(array $candidates): array
    {
        return [];
    }
}
