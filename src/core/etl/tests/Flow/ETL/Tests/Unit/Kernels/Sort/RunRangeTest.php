<?php

declare(strict_types=1);

namespace Flow\ETL\Tests\Unit\Kernels\Sort;

use Flow\ETL\Kernels\Sort\RunRange;
use Flow\ETL\Tests\FlowTestCase;
use Flow\ETL\Values\Rows;
use Flow\ETL\Values\Sort\RowOrder;
use Flow\ETL\Values\Sort\SortColumn;
use Generator;

use function array_map;
use function Flow\ETL\DSL\array_to_rows;
use function Flow\ETL\DSL\int_schema;
use function Flow\ETL\DSL\schema;
use function Flow\Types\DSL\type_integer;
use function Flow\Types\DSL\type_list;
use function iterator_to_array;
use function range;

final class RunRangeTest extends FlowTestCase
{
    /**
     * @param list<int> $keys
     */
    public static function keys(array $keys): Rows
    {
        return array_to_rows(array_map(static fn(int $k): array => ['k' => $k], $keys), schema(int_schema('k')));
    }

    /**
     * @param list<list<int>> $batches
     *
     * @return Generator<Rows>
     */
    public static function stream(array $batches): Generator
    {
        foreach ($batches as $batch) {
            yield self::keys($batch);
        }
    }

    public static function range(?int $lower, ?int $upper): RunRange
    {
        return new RunRange(
            new RowOrder([new SortColumn('k')]),
            $lower === null ? null : self::keys([$lower]),
            $upper === null ? null : self::keys([$upper]),
        );
    }

    /**
     * @param Generator<Rows> $rows
     *
     * @return list<int>
     */
    public static function ids(Generator $rows): array
    {
        $ids = [];

        foreach ($rows as $batch) {
            $ids = [...$ids, ...type_list(type_integer())->assert($batch->reduceToArray('k'))];
        }

        return $ids;
    }

    public function test_start_is_the_section_before_the_lower_bound(): void
    {
        static::assertSame(100, self::range(150, null)->startOffset(self::keys([1, 100, 200]), [0, 100, 200]));
        static::assertSame(0, self::range(50, null)->startOffset(self::keys([1, 100, 200]), [0, 100, 200]));
        static::assertSame(200, self::range(999, null)->startOffset(self::keys([1, 100, 200]), [0, 100, 200]));
    }

    public function test_a_lower_bound_equal_to_a_section_first_key_starts_one_section_earlier(): void
    {
        static::assertSame(0, self::range(100, null)->startOffset(self::keys([1, 100, 200]), [0, 100, 200]));
        static::assertSame(100, self::range(200, null)->startOffset(self::keys([1, 100, 200]), [0, 100, 200]));
    }

    public function test_rows_are_trimmed_to_the_range(): void
    {
        static::assertSame(
            range(5, 11),
            self::ids(self::range(5, 12)->rows(self::stream([range(1, 4), range(5, 8), range(9, 14), range(15, 20)]))),
        );
        static::assertSame([5, 5, 5], self::ids(self::range(5, 6)->rows(self::stream([[1, 5, 5], [5, 6, 7]]))));
    }

    public function test_a_batch_entirely_below_the_upper_bound_passes_through_as_it_is(): void
    {
        $first = self::keys([1, 2, 3]);
        $second = self::keys([4, 5, 6]);
        $third = self::keys([7, 8, 9]);

        $batches = iterator_to_array(
            self::range(2, 8)
                ->rows(
                    (static function () use ($first, $second, $third): Generator {
                        yield $first;

                        yield $second;

                        yield $third;
                    })(),
                ),
            false,
        );

        static::assertSame([2, 3], type_list(type_integer())->assert($batches[0]->reduceToArray('k')));
        static::assertSame($second, $batches[1]);
        static::assertSame([7], type_list(type_integer())->assert($batches[2]->reduceToArray('k')));
    }

    public function test_reading_stops_at_the_upper_bound(): void
    {
        $pulled = 0;

        static::assertSame(
            range(1, 6),
            self::ids(
                self::range(null, 7)
                    ->rows(
                        (static function () use (&$pulled): Generator {
                            foreach ([range(1, 4), range(5, 8), range(9, 12), range(13, 16)] as $batch) {
                                $pulled++;

                                yield self::keys($batch);
                            }
                        })(),
                    ),
            ),
        );
        static::assertSame(2, $pulled);
    }

    public function test_open_ends(): void
    {
        static::assertSame(
            range(1, 8),
            self::ids(self::range(null, null)->rows(self::stream([range(1, 4), range(5, 8)]))),
        );
        static::assertSame(
            range(3, 8),
            self::ids(self::range(3, null)->rows(self::stream([range(1, 4), range(5, 8)]))),
        );
        static::assertSame([], self::ids(self::range(9, null)->rows(self::stream([range(1, 4), range(5, 8)]))));
        static::assertSame(0, self::range(null, null)->startOffset(self::keys([1, 100]), [0, 100]));
    }

    public function test_an_empty_run_yields_nothing(): void
    {
        static::assertSame([], iterator_to_array(self::range(1, 5)->rows(self::stream([[]])), false));
    }

    public function test_an_empty_batch_does_not_end_the_run(): void
    {
        static::assertSame([1, 2, 3, 4], self::ids(self::range(null, null)->rows(self::stream([[], range(1, 4)]))));
    }
}
