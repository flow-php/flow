<?php

declare(strict_types=1);

namespace Flow\Website\Model;

use function arsort;
use function ksort;

final readonly class TagCounts
{
    /**
     * @param array<string, int> $actions
     * @param array<string, int> $tags
     */
    private function __construct(
        private array $actions,
        private array $tags,
    ) {}

    /**
     * @param iterable<array{actions: list<string>, tags: list<string>, ...}> $cards
     */
    public static function fromCards(iterable $cards): self
    {
        $actions = [];
        $tags = [];

        foreach ($cards as $card) {
            foreach ($card['actions'] as $action) {
                $actions[$action] = ($actions[$action] ?? 0) + 1;
            }

            foreach ($card['tags'] as $tag) {
                $tags[$tag] = ($tags[$tag] ?? 0) + 1;
            }
        }

        ksort($actions);
        arsort($actions);
        ksort($tags);

        return new self($actions, $tags);
    }

    /**
     * @return array<string, int>
     */
    public function actions(): array
    {
        return $this->actions;
    }

    /**
     * @return array<string, int>
     */
    public function tags(): array
    {
        return $this->tags;
    }
}
