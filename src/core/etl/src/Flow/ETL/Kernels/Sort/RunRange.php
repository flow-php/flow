<?php

declare(strict_types=1);

namespace Flow\ETL\Kernels\Sort;

use Flow\ETL\Values\Rows;
use Flow\ETL\Values\Sort\RowOrder;
use Generator;

use function range;

final readonly class RunRange
{
    /**
     * @param null|Rows $lower one key row, inclusive; null = unbounded
     * @param null|Rows $upper one key row, exclusive; null = unbounded
     */
    public function __construct(
        private RowOrder $order,
        private ?Rows $lower,
        private ?Rows $upper,
    ) {}

    /**
     * @param Generator<Rows> $run
     *
     * @return Generator<Rows>
     */
    public function rows(Generator $run): Generator
    {
        $lower = $this->lower === null ? null : $this->order->keys($this->lower);
        $upper = $this->upper === null ? null : $this->order->keys($this->upper);

        foreach ($run as $batch) {
            if ($batch->isEmpty()) {
                continue;
            }

            $count = $batch->count();
            $from = 0;
            $keys = null;

            if ($lower !== null) {
                $keys = $this->order->keys($batch);
                $from = $this->order->firstAfter($keys, 0, $count, $lower, 0, false);

                if ($from === $count) {
                    continue;
                }

                $lower = null;
            }

            // a batch whose last row sorts before the upper bound is in the range whole: one key row, not a batch
            if (
                $upper !== null
                && $keys === null
                && $this->order->compare($this->order->keys($batch->slice($count - 1, 1)), 0, $upper, 0) < 0
            ) {
                yield $batch;

                continue;
            }

            $keys ??= $this->order->keys($batch);
            $to = $upper === null ? $count : $this->order->firstAfter($keys, $from, $count, $upper, 0, false);

            if ($to > $from) {
                yield $from === 0 && $to === $count ? $batch : $batch->slice($from, $to - $from);
            }

            if ($to < $count) {
                return;
            }
        }
    }

    /**
     * @param Rows $firsts one key row per section
     * @param list<int> $offsets
     */
    public function startOffset(Rows $firsts, array $offsets): int
    {
        if ($this->lower === null || $firsts->isEmpty()) {
            return 0;
        }

        $keys = $this->order->keys($firsts);
        $lower = $this->order->keys($this->lower);
        $start = 0;

        foreach (range(0, $firsts->count() - 1) as $section) {
            // strictly before: rows equal to $lower may end the section before
            if ($this->order->compare($keys, $section, $lower, 0) < 0) {
                $start = $offsets[$section] ?? $start;
            } else {
                break;
            }
        }

        return $start;
    }
}
