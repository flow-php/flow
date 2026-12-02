<?php

declare(strict_types=1);

namespace Flow\Website\Tests\Unit\Model;

use Flow\Website\Model\TagCounts;
use PHPUnit\Framework\TestCase;

final class TagCountsTest extends TestCase
{
    public function test_actions_are_counted_and_sorted_by_count_then_name(): void
    {
        $counts = TagCounts::fromCards([
            ['actions' => ['Read'], 'tags' => []],
            ['actions' => ['Write'], 'tags' => []],
            ['actions' => ['Read'], 'tags' => []],
            ['actions' => ['Join'], 'tags' => []],
        ]);

        static::assertSame(['Read' => 2, 'Join' => 1, 'Write' => 1], $counts->actions());
    }

    public function test_no_cards_give_no_counts(): void
    {
        $counts = TagCounts::fromCards([]);

        static::assertSame([], $counts->actions());
        static::assertSame([], $counts->tags());
    }

    public function test_tags_are_counted_and_sorted_by_name(): void
    {
        $counts = TagCounts::fromCards([
            ['actions' => [], 'tags' => ['CSV', 'JSON']],
            ['actions' => [], 'tags' => ['CSV']],
        ]);

        static::assertSame(['CSV' => 2, 'JSON' => 1], $counts->tags());
    }
}
