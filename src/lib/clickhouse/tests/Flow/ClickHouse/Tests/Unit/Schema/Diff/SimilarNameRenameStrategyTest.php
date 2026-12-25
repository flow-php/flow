<?php

declare(strict_types=1);

namespace Flow\ClickHouse\Tests\Unit\Schema\Diff;

use Flow\ClickHouse\Schema\Diff\RenameCandidate;
use Flow\ClickHouse\Schema\Diff\SimilarNameRenameStrategy;
use Generator;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\Attributes\TestWith;
use PHPUnit\Framework\TestCase;

final class SimilarNameRenameStrategyTest extends TestCase
{
    /**
     * @return Generator<string, array{list<RenameCandidate>, list<RenameCandidate>}>
     */
    public static function candidates(): Generator
    {
        yield 'none' => [[], []];
        yield 'one, also when the names are not similar' => [
            [new RenameCandidate('xyz', 'abc')],
            [new RenameCandidate('xyz', 'abc')],
        ];
        yield 'each with each, by the most similar names' => [
            [
                new RenameCandidate('net_commission', 'net_commission_cents'),
                new RenameCandidate('net_commission', 'retail_agency_commission_cents'),
                new RenameCandidate('net_commission', 'total_commission_cents'),
                new RenameCandidate('retail_agency_commission', 'net_commission_cents'),
                new RenameCandidate('retail_agency_commission', 'retail_agency_commission_cents'),
                new RenameCandidate('retail_agency_commission', 'total_commission_cents'),
                new RenameCandidate('total_commission', 'net_commission_cents'),
                new RenameCandidate('total_commission', 'retail_agency_commission_cents'),
                new RenameCandidate('total_commission', 'total_commission_cents'),
            ],
            [
                new RenameCandidate('retail_agency_commission', 'retail_agency_commission_cents'),
                new RenameCandidate('total_commission', 'total_commission_cents'),
                new RenameCandidate('net_commission', 'net_commission_cents'),
            ],
        ];
        yield 'names below the threshold' => [
            [
                new RenameCandidate('xyz_completely_different', 'foo'),
                new RenameCandidate('xyz_completely_different', 'bar'),
            ],
            [],
        ];
        yield 'two added names below the threshold for one removed name' => [
            [new RenameCandidate('bbb', 'a'), new RenameCandidate('ccc', 'a')],
            [],
        ];
        yield 'the most similar name wins' => [
            [new RenameCandidate('full_name', 'first_name'), new RenameCandidate('full_name', 'last_name')],
            [new RenameCandidate('full_name', 'last_name')],
        ];
        yield 'two added names for one removed name' => [
            [new RenameCandidate('col_x', 'col_old'), new RenameCandidate('col_y', 'col_old')],
            [new RenameCandidate('col_x', 'col_old')],
        ];
        yield 'two pairs that share a candidate, the most similar first' => [
            [
                new RenameCandidate('email', 'email_address'),
                new RenameCandidate('name', 'email_address'),
                new RenameCandidate('name', 'full_name'),
            ],
            [new RenameCandidate('name', 'full_name'), new RenameCandidate('email', 'email_address')],
        ];
        yield 'a clear pair, then two that are not' => [
            [
                new RenameCandidate('amount', 'amount_cents'),
                new RenameCandidate('amount', 'total_cents'),
                new RenameCandidate('total', 'amount_cents'),
                new RenameCandidate('total', 'total_cents'),
                new RenameCandidate('unique_col', 'old_unique_col'),
            ],
            [
                new RenameCandidate('unique_col', 'old_unique_col'),
                new RenameCandidate('amount', 'amount_cents'),
                new RenameCandidate('total', 'total_cents'),
            ],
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
        static::assertEquals($matches, new SimilarNameRenameStrategy()->resolve($candidates));
    }

    public function test_renames_are_allowed(): void
    {
        static::assertTrue(new SimilarNameRenameStrategy()->allowsRenames());
    }

    #[TestWith([66.6, 1])]
    #[TestWith([66.7, 0])]
    public function test_the_threshold(float $threshold, int $matches): void
    {
        static::assertCount($matches, new SimilarNameRenameStrategy($threshold)->resolve([
            new RenameCandidate('full_name', 'xyz'),
            new RenameCandidate('full_name', 'last_name'),
        ]));
    }

    #[TestWith(['abcd', 'abxy', 1])]
    #[TestWith(['abcd', 'axyz', 0])]
    public function test_the_default_threshold_is_half_of_the_name(string $added, string $removed, int $matches): void
    {
        static::assertCount($matches, new SimilarNameRenameStrategy()->resolve([
            new RenameCandidate($added, $removed),
            new RenameCandidate($added, '----'),
        ]));
    }
}
