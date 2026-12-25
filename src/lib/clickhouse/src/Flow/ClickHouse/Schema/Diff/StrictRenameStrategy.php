<?php

declare(strict_types=1);

namespace Flow\ClickHouse\Schema\Diff;

final readonly class StrictRenameStrategy implements RenameStrategy
{
    public function allowsRenames(): bool
    {
        return true;
    }

    public function resolve(array $candidates): array
    {
        $countByAdded = [];
        $countByRemoved = [];

        foreach ($candidates as $candidate) {
            $countByAdded[$candidate->addedName] = ($countByAdded[$candidate->addedName] ?? 0) + 1;
            $countByRemoved[$candidate->removedName] = ($countByRemoved[$candidate->removedName] ?? 0) + 1;
        }

        $matches = [];

        foreach ($candidates as $candidate) {
            if ($countByAdded[$candidate->addedName] === 1 && $countByRemoved[$candidate->removedName] === 1) {
                $matches[] = $candidate;
            }
        }

        return $matches;
    }
}
