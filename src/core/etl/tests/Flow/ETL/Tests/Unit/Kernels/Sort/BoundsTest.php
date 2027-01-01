<?php

declare(strict_types=1);

namespace Flow\ETL\Tests\Unit\Kernels\Sort;

use Flow\ETL\Kernels\Sort\Bounds;
use Flow\ETL\Tests\FlowTestCase;
use Flow\ETL\Values\Column\PhpBackend;
use Flow\ETL\Values\NullsOrder;
use Flow\ETL\Values\Rows;
use PHPUnit\Framework\Attributes\TestWith;

use function array_map;
use function Flow\ETL\DSL\array_to_rows;
use function Flow\ETL\DSL\int_schema;
use function Flow\ETL\DSL\ref;
use function Flow\ETL\DSL\schema;
use function range;

final class BoundsTest extends FlowTestCase
{
    /**
     * @param list<null|int> $keys
     */
    public static function keys(array $keys): Rows
    {
        return array_to_rows(array_map(static fn(?int $k): array => ['k' => $k], $keys), schema(int_schema('k', true)));
    }

    public function test_equal_weights_cut_equal_ranges(): void
    {
        static::assertSame(
            [5, 10, 15],
            new Bounds([ref('k')->asc()], new PhpBackend())->of(
                [self::keys(range(1, 10)), self::keys(range(11, 20))],
                [1.0, 1.0],
                4,
            )->reduceToArray('k'),
        );
    }

    public function test_a_heavier_sample_moves_the_bound(): void
    {
        static::assertSame(
            [7],
            new Bounds([ref('k')->asc()], new PhpBackend())->of(
                [self::keys(range(1, 10)), self::keys(range(11, 20))],
                [3.0, 1.0],
                2,
            )->reduceToArray('k'),
        );
    }

    public function test_a_duplicate_bound_is_skipped(): void
    {
        static::assertSame(
            [5, 9],
            new Bounds([ref('k')->asc()], new PhpBackend())->of(
                [self::keys([1, 5, 5, 5, 5, 5, 5, 5, 5, 9])],
                [1.0],
                4,
            )->reduceToArray('k'),
        );
    }

    public function test_descending_and_nulls_follow_row_order(): void
    {
        static::assertSame(
            [4],
            new Bounds([ref('k')->desc(NullsOrder::LAST)], new PhpBackend())->of(
                [self::keys([null, 1, 2, 3, 4, 5, 6, 7, 8, null])],
                [1.0],
                2,
            )->reduceToArray('k'),
        );
    }

    public function test_no_sample_or_one_partition_gives_no_bound(): void
    {
        static::assertSame(0, new Bounds([ref('k')->asc()], new PhpBackend())->of([], [], 4)->count());
        static::assertSame(
            0,
            new Bounds([ref('k')->asc()], new PhpBackend())->of([self::keys([1, 2])], [1.0], 1)->count(),
        );
    }

    #[TestWith([1, 1, 300])]
    #[TestWith([8, 6, 400])]
    #[TestWith([8, 1_000, 3])]
    #[TestWith([20_000, 1, 3_000_000])]
    #[TestWith([1, 1_000_000, 1])]
    #[TestWith([0, 1, 1])]
    #[TestWith([1, 0, 300])]
    public function test_sample_size(int $partitions, int $tasks, int $expected): void
    {
        static::assertSame($expected, Bounds::sampleSize($partitions, $tasks));
    }
}
