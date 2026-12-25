<?php

declare(strict_types=1);

namespace Flow\ClickHouse\Tests\Unit\Migrations\VersionGenerator;

use DateTimeImmutable;
use Flow\ClickHouse\Migrations\Store\ExecutedMigration;
use Flow\ClickHouse\Migrations\Version;
use Flow\ClickHouse\Migrations\VersionGenerator\SequentialVersionGenerator;
use Flow\ClickHouse\Tests\Double\FakeMigrationRepository;
use Flow\ClickHouse\Tests\Double\FakeMigrationStore;
use Flow\ClickHouse\Tests\Mother\AvailableMigrationMother;
use PHPUnit\Framework\Attributes\TestWith;
use PHPUnit\Framework\TestCase;

use function array_map;

final class SequentialVersionGeneratorTest extends TestCase
{
    #[TestWith([5, '00001'])]
    #[TestWith([3, '001'])]
    public function test_the_first_version(int $padding, string $version): void
    {
        static::assertSame(
            $version,
            (string) new SequentialVersionGenerator(
                new FakeMigrationStore(),
                new FakeMigrationRepository(),
                $padding,
            )->generate(),
        );
    }

    /**
     * @param list<string> $executed
     * @param list<string> $available
     */
    #[TestWith([['00001', '00003', '00002'], [], '00004'])]
    #[TestWith([[], ['00001', '00002'], '00003'])]
    #[TestWith([['00001'], ['00001', '00005'], '00006'])]
    #[TestWith([['00007'], ['00001'], '00008'])]
    #[TestWith([[], ['00009', '00010'], '00011'])]
    #[TestWith([['99999', '100000'], [], '100001'])]
    #[TestWith([[], ['99999', '100000'], '100001'])]
    public function test_the_version_after_the_highest_one(array $executed, array $available, string $next): void
    {
        $store = new FakeMigrationStore();

        foreach ($executed as $version) {
            $store->record(ExecutedMigration::executed(Version::fromString($version), new DateTimeImmutable(), 100, 1));
        }

        static::assertSame(
            $next,
            (string) new SequentialVersionGenerator(
                $store,
                new FakeMigrationRepository(...array_map(AvailableMigrationMother::irreversible(...), $available)),
            )->generate(),
        );
    }
}
