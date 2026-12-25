<?php

declare(strict_types=1);

namespace Flow\ClickHouse\Tests\Unit\Schema\Diff;

use Flow\ClickHouse\Schema\Diff\RenameCandidate;
use Flow\ClickHouse\Schema\Diff\StrictRenameStrategy;
use Generator;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;

final class StrictRenameStrategyTest extends TestCase
{
    /**
     * @return Generator<string, array{list<RenameCandidate>, list<RenameCandidate>}>
     */
    public static function candidates(): Generator
    {
        yield 'none' => [[], []];
        yield 'one' => [[new RenameCandidate('full_name', 'name')], [new RenameCandidate('full_name', 'name')]];
        yield 'two that do not meet' => [
            [new RenameCandidate('col_a', 'col_x'), new RenameCandidate('col_b', 'col_y')],
            [new RenameCandidate('col_a', 'col_x'), new RenameCandidate('col_b', 'col_y')],
        ];
        yield 'one added name for two removed names' => [
            [
                new RenameCandidate('net_commission', 'net_commission_cents'),
                new RenameCandidate('net_commission', 'total_commission_cents'),
            ],
            [],
        ];
        yield 'two added names for one removed name' => [
            [new RenameCandidate('col_a', 'col_old'), new RenameCandidate('col_b', 'col_old')],
            [],
        ];
        yield 'one clear and one that is not' => [
            [
                new RenameCandidate('unique_col', 'old_unique'),
                new RenameCandidate('ambiguous', 'old_x'),
                new RenameCandidate('ambiguous', 'old_y'),
            ],
            [new RenameCandidate('unique_col', 'old_unique')],
        ];
        yield 'each with each' => [
            [
                new RenameCandidate('a', 'x'),
                new RenameCandidate('a', 'y'),
                new RenameCandidate('b', 'x'),
                new RenameCandidate('b', 'y'),
            ],
            [],
        ];
        yield 'names that are numbers' => [[new RenameCandidate('2', '1')], [new RenameCandidate('2', '1')]];
    }

    /**
     * @param list<RenameCandidate> $candidates
     * @param list<RenameCandidate> $matches
     */
    #[DataProvider('candidates')]
    public function test_resolve(array $candidates, array $matches): void
    {
        static::assertEquals($matches, new StrictRenameStrategy()->resolve($candidates));
    }

    public function test_renames_are_allowed(): void
    {
        static::assertTrue(new StrictRenameStrategy()->allowsRenames());
    }
}
