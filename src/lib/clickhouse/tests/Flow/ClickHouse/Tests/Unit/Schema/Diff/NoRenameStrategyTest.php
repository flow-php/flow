<?php

declare(strict_types=1);

namespace Flow\ClickHouse\Tests\Unit\Schema\Diff;

use Flow\ClickHouse\Schema\Diff\NoRenameStrategy;
use Flow\ClickHouse\Schema\Diff\RenameCandidate;
use PHPUnit\Framework\TestCase;

final class NoRenameStrategyTest extends TestCase
{
    public function test_no_candidates(): void
    {
        static::assertSame([], new NoRenameStrategy()->resolve([]));
    }

    public function test_renames_are_not_allowed(): void
    {
        static::assertFalse(new NoRenameStrategy()->allowsRenames());
    }

    public function test_candidates_are_never_renames(): void
    {
        static::assertSame(
            [],
            new NoRenameStrategy()->resolve([
                new RenameCandidate('full_name', 'name'),
                new RenameCandidate('col_b', 'col_y'),
            ]),
        );
    }
}
