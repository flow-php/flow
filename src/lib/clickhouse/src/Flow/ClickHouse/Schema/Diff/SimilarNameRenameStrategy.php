<?php

declare(strict_types=1);

namespace Flow\ClickHouse\Schema\Diff;

use function array_key_exists;
use function similar_text;
use function strlen;
use function usort;

final readonly class SimilarNameRenameStrategy implements RenameStrategy
{
    /**
     * @param float $threshold the lowest similarity of two names in percent, if a name has more than one candidate
     */
    public function __construct(
        private float $threshold = 50.0,
    ) {}

    public function allowsRenames(): bool
    {
        return true;
    }

    public function resolve(array $candidates): array
    {
        $matches = new StrictRenameStrategy()->resolve($candidates);
        $added = [];
        $removed = [];

        foreach ($matches as $match) {
            $added[$match->addedName] = true;
            $removed[$match->removedName] = true;
        }

        $pairs = [];

        foreach ($candidates as $candidate) {
            $score =
                (similar_text($candidate->addedName, $candidate->removedName) * 200)
                / (strlen($candidate->addedName) + strlen($candidate->removedName));

            if ($score >= $this->threshold) {
                $pairs[] = [$candidate, $score];
            }
        }

        usort($pairs, static fn(array $a, array $b): int => $b[1] <=> $a[1]);

        foreach ($pairs as [$candidate]) {
            if (
                array_key_exists($candidate->addedName, $added) || array_key_exists($candidate->removedName, $removed)
            ) {
                continue;
            }

            $matches[] = $candidate;
            $added[$candidate->addedName] = true;
            $removed[$candidate->removedName] = true;
        }

        return $matches;
    }
}
