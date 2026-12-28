<?php

declare(strict_types=1);

namespace Flow\ETL\Tests\Unit\IO\Extractor\File;

use Flow\ETL\IO\Extractor\File\PathPartitionsRow;
use Flow\ETL\Tests\FlowTestCase;
use Flow\Filesystem\FileStatus;
use PHPUnit\Framework\Attributes\TestWith;

use function array_keys;
use function Flow\Filesystem\DSL\path;

final class PathPartitionsRowTest extends FlowTestCase
{
    public function test_the_schema_names_every_column_of_the_row_and_no_partition_column(): void
    {
        static::assertSame(
            array_keys(new PathPartitionsRow()->row(new FileStatus(path('memory://dir/year=2024/a.csv'), true))),
            new PathPartitionsRow()->schema()->names(),
        );
    }

    public function test_a_file_is_described_by_its_uri_and_its_partitions(): void
    {
        static::assertSame(
            ['path' => 'memory://dir/year=2024/month=01/a.csv', 'partitions' => ['year' => '2024', 'month' => '01']],
            new PathPartitionsRow()->row(new FileStatus(path('memory://dir/year=2024/month=01/a.csv'), true)),
        );
    }

    /**
     * @param array<array-key, string> $partitions
     */
    #[TestWith(['1=a/b=c', [1 => 'a', 'b' => 'c']])]
    #[TestWith(['1=a/7=c', [1 => 'a', 7 => 'c']])]
    public function test_a_numeric_partition_name_stays_the_key(string $directory, array $partitions): void
    {
        static::assertSame(
            $partitions,
            new PathPartitionsRow()->row(new FileStatus(path("memory://dir/{$directory}/a.csv"), true))['partitions'],
        );
    }

    public function test_a_file_outside_partitions_has_none(): void
    {
        static::assertSame(
            [],
            new PathPartitionsRow()->row(new FileStatus(path('memory://dir/a.csv'), true))['partitions'],
        );
    }
}
