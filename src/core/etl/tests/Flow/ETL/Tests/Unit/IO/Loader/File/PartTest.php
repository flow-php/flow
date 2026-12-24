<?php

declare(strict_types=1);

namespace Flow\ETL\Tests\Unit\IO\Loader\File;

use Flow\ETL\Foundation\Exception\InvalidArgumentException;
use Flow\ETL\IO\Loader\File\Part;
use Flow\ETL\IO\Loader\Partitioning;
use Flow\ETL\Tests\FlowTestCase;
use Flow\Filesystem\Path;
use PHPUnit\Framework\Attributes\DoesNotPerformAssertions;
use PHPUnit\Framework\Attributes\TestWith;

use function array_map;
use function Flow\Filesystem\DSL\path;
use function max;

final class PartTest extends FlowTestCase
{
    #[TestWith([0, 1, false, '00000'])]
    #[TestWith([3, 160, false, '00003'])]
    #[TestWith([12345, 200000, false, '012345'])]
    #[TestWith([3, 160, true, '00003-1a2b3c4d5e6f7a8b'])]
    #[TestWith([3, 1000000, false, '000003'])]
    #[TestWith([3, 100001, false, '000003'])]
    public function test_name(int $index, int $splits, bool $append, string $expected): void
    {
        static::assertSame($expected, new Part(max(0, $index), max(1, $splits), '1a2b3c4d5e6f7a8b', $append)->name());
    }

    public function test_normalize_round_trips(): void
    {
        $part = new Part(3, 160, '1a2b3c4d5e6f7a8b', true);

        static::assertSame(
            ['index' => 3, 'splits' => 160, 'run' => '1a2b3c4d5e6f7a8b', 'append' => true],
            $part->normalize(),
        );
        static::assertEquals($part, Part::fromArray($part->normalize()));
    }

    public function test_a_rebuilt_part_clamps_index_and_splits_to_their_lowest_values(): void
    {
        static::assertEquals(
            new Part(0, 1, '1a2b3c4d5e6f7a8b', false),
            Part::fromArray(['index' => -1, 'splits' => 0, 'run' => '1a2b3c4d5e6f7a8b', 'append' => false]),
        );
        static::assertEquals(
            new Part(0, 1, '1a2b3c4d5e6f7a8b', false),
            Part::fromArray(['index' => 0, 'splits' => 1, 'run' => '1a2b3c4d5e6f7a8b', 'append' => false]),
        );
    }

    public function test_fill_replaces_the_placeholder_in_the_basename(): void
    {
        static::assertSame(
            'file:///out/orders.parquet/part-00003.parquet',
            new Part(3, 10, 'abcd', false)->fill(path('file:///out/orders.parquet/part-{part}.parquet'))->uri(),
        );
        static::assertSame(
            'file:///out/orders-00000-abcd.csv',
            new Part(0, 1, 'abcd', true)->fill(path('file:///out/orders-{part}.csv'))->uri(),
        );
    }

    public function test_fill_without_placeholder_is_identity(): void
    {
        $destination = path('file:///out/orders.csv');

        static::assertSame($destination, new Part(3, 10, 'abcd', false)->fill($destination));
    }

    public function test_a_placeholder_in_a_directory_is_refused(): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessageIsOrContains('names a file, not a directory');

        new Part(3, 10, 'abcd', false)->fill(path('file:///out/{part}/orders.csv'));
    }

    public function test_in(): void
    {
        static::assertTrue(Part::in(path('file:///out/part-{part}.csv')));
        static::assertFalse(Part::in(path('file:///out/part-{dept}.csv')));
    }

    public function test_glob(): void
    {
        static::assertSame('file:///out/part-*.csv', Part::glob(path('file:///out/part-{part}.csv'), false)->uri());
        static::assertSame('file:///out/**/part-*.csv', Part::glob(path('file:///out/part-{part}.csv'), true)->uri());
        static::assertSame(
            'file:///out/*/**/part-*.csv',
            Part::glob(path('file:///out/{dept}/part-{part}.csv'), true)->uri(),
        );
    }

    public function test_a_serial_run_id_is_run_length_hex_characters(): void
    {
        static::assertMatchesRegularExpression('/^[0-9a-f]{16}$/', Part::serialRun());
    }

    public function test_stale_parts_of_a_partitioned_file_are_globbed_in_its_partition_directory_only(): void
    {
        static::assertSame(
            ['memory://out/year=2024/*.csv'],
            array_map(
                static fn(Path $glob): string => $glob->uri(),
                Part::stale(path('memory://out/year=2024/00000.csv'), path('memory://out/{part}.csv')),
            ),
        );
    }

    /**
     * @param list<string> $expected
     */
    #[TestWith([
        'file:///orders.jsonl',
        'file:///orders.jsonl',
        ['file:///orders.jsonl', 'file:///orders-????????????????.jsonl'],
    ])]
    #[TestWith(['file:///00000.jsonl', 'file:///{part}.jsonl', ['file:///*.jsonl']])]
    public function test_stale_files_in_the_root_are_globbed_in_the_root(
        string $file,
        string $destination,
        array $expected,
    ): void {
        static::assertSame($expected, array_map(
            static fn(Path $glob): string => $glob->uri(),
            Part::stale(path($file), path($destination)),
        ));
    }

    public function test_beside_a_file_in_the_root_stays_in_the_root(): void
    {
        static::assertSame(
            'file:///orders-1a2b3c4d5e6f7a8b.jsonl',
            new Part(0, 1, '1a2b3c4d5e6f7a8b', true)->beside(path('file:///orders.jsonl'))->uri(),
        );
    }

    public function test_an_appended_sibling_keeps_the_case_of_the_extension(): void
    {
        static::assertSame(
            'memory://out/orders-1a2b3c4d5e6f7a8b.JSONL',
            new Part(0, 1, '1a2b3c4d5e6f7a8b', true)->beside(path('memory://out/orders.JSONL'))->uri(),
        );
        static::assertSame(
            ['memory://out/orders.JSONL', 'memory://out/orders-????????????????.JSONL'],
            array_map(
                static fn(Path $glob): string => $glob->uri(),
                Part::stale(path('memory://out/orders.JSONL'), path('memory://out/orders.JSONL')),
            ),
        );
    }

    public function test_refuse_reserved_throws_for_a_part_column(): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessageIsOrContains('cannot name the partition column "part"');

        Part::refuseReserved(path('file:///out/{part}/orders-{part}.csv'), Partitioning::by('part'));
    }

    #[DoesNotPerformAssertions]
    public function test_refuse_reserved_allows_other_columns_and_plain_destinations(): void
    {
        Part::refuseReserved(path('file:///out/orders-{part}.csv'), Partitioning::by('dept'));
        Part::refuseReserved(path('file:///out/orders.csv'), Partitioning::by('part'));
        Part::refuseReserved(path('file:///out/orders-{part}.csv'), Partitioning::none());
    }
}
