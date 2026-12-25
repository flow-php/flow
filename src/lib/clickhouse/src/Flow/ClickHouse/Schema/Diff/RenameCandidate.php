<?php

declare(strict_types=1);

namespace Flow\ClickHouse\Schema\Diff;

final readonly class RenameCandidate
{
    public function __construct(
        public string $addedName,
        public string $removedName,
    ) {}
}
