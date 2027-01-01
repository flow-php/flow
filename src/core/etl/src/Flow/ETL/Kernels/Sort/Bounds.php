<?php

declare(strict_types=1);

namespace Flow\ETL\Kernels\Sort;

use Flow\ETL\Values\Column\Backend;
use Flow\ETL\Values\Rows;
use Flow\ETL\Values\Schema;
use Flow\ETL\Values\Sort\RowOrder;
use Flow\ETL\Values\Sort\SortColumn;

use function array_sum;
use function ceil;
use function count;
use function max;
use function min;
use function range;

// a port of Spark's RangePartitioner.determineBounds, sample sizing included
final readonly class Bounds
{
    public const int SAMPLES_PER_PARTITION = 100;

    public const int MAX_SAMPLES = 1_000_000;

    public const int OVERSAMPLING = 3;

    /**
     * @param list<SortColumn> $columns
     */
    public function __construct(
        private array $columns,
        private Backend $backend,
    ) {}

    /**
     * @return int<1, max>
     */
    public static function sampleSize(int $partitions, int $tasks): int
    {
        return max(
            1,
            (int) ceil(
                (min(self::SAMPLES_PER_PARTITION * $partitions, self::MAX_SAMPLES) * self::OVERSAMPLING)
                / max(1, $tasks),
            ),
        );
    }

    /**
     * @param list<Rows> $samples
     * @param list<float> $weights per sample
     *
     * @return Rows at most $partitions - 1 key rows, strictly ascending
     */
    public function of(array $samples, array $weights, int $partitions): Rows
    {
        $rows = [];
        $rowWeights = [];

        foreach ($samples as $position => $sample) {
            if ($sample->isEmpty()) {
                continue;
            }

            $rows[] = $sample;

            foreach (range(1, $sample->count()) as $_) {
                $rowWeights[] = $weights[$position] ?? 1.0;
            }
        }

        if ($rows === [] || $partitions < 2) {
            return Rows::empty($rows === [] ? new Schema() : $rows[0]->schema(), $this->backend);
        }

        $all = Rows::concat($rows[0]->schema(), $this->backend, ...$rows);
        $order = new RowOrder($this->columns);
        $keys = $order->keys($all);
        $permutation = $order->permutation($keys, $all->count());
        $step = array_sum($rowWeights) / $partitions;
        $target = $step;
        $cumulative = 0.0;
        $bounds = [];
        $previous = null;

        foreach ($permutation as $index) {
            $cumulative += $rowWeights[$index];

            // a bound must sort strictly after the previous one, so one key never spans two ranges
            if (
                $cumulative >= $target
                && ($previous === null || $order->compare($keys, $index, $keys, $previous) > 0)
            ) {
                $bounds[] = $index;
                $previous = $index;
                $target += $step;

                if (count($bounds) === ($partitions - 1)) {
                    break;
                }
            }
        }

        return $all->gather($bounds);
    }
}
