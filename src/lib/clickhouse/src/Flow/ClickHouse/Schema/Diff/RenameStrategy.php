<?php

declare(strict_types=1);

namespace Flow\ClickHouse\Schema\Diff;

interface RenameStrategy
{
    /**
     * @return bool false: no pair is compared on the server, and no table is a rename
     */
    public function allowsRenames(): bool;

    /**
     * @param list<RenameCandidate> $candidates pairs that differ only in the name
     *
     * @return list<RenameCandidate> the pairs that are renames
     */
    public function resolve(array $candidates): array;
}
