<?php

declare(strict_types=1);

namespace Flow\ETL\Runtime\Launcher;

use Flow\ETL\Foundation\Exception\InvalidArgumentException;

use function ceil;
use function max;
use function min;

use const PHP_INT_MAX;

final readonly class Capacity
{
    public const int MIN_SPLIT_BYTES = 4 << 20;

    /**
     * @param int<1, max> $slots concurrent workers across all launches of one launcher
     * @param int<1, max> $splitBytes largest split a read asks its source for
     * @param int<1, max> $thresholdBytes per worker
     * @param int<1, max> $maxWorkers per launch
     */
    public function __construct(
        public int $slots = 1,
        public int $splitBytes = 128 << 20,
        public int $thresholdBytes = 8 << 20,
        public int $maxWorkers = PHP_INT_MAX,
    ) {
        foreach ([
            'slots' => $slots,
            'splitBytes' => $splitBytes,
            'thresholdBytes' => $thresholdBytes,
            'maxWorkers' => $maxWorkers,
        ] as $name => $value) {
            // @mago-ignore analysis:docblock-type-contradiction,redundant-condition-given-docblock-type
            if ($value < 1) {
                throw new InvalidArgumentException("Capacity {$name} must be at least 1");
            }
        }
    }

    /**
     * Spark's maxSplitBytes formula.
     *
     * @param int<0, max> $totalBytes
     * @param int<1, max> $concurrency
     *
     * @return int<1, max>
     */
    public function splitBytes(int $totalBytes, int $concurrency): int
    {
        if ($totalBytes === 0) {
            return $this->splitBytes;
        }

        return max(1, min($this->splitBytes, max(self::MIN_SPLIT_BYTES, (int) ceil($totalBytes / $concurrency))));
    }

    /**
     * @param int<1, max> $workers
     *
     * @return int<1, max>
     */
    public function partitions(int $workers): int
    {
        $partitions = 1;

        while ($partitions < $workers) {
            $partitions *= 2;
        }

        return $partitions;
    }

    /**
     * @param int<0, max> $units
     * @param int<0, max> $bytes 0 = unknown, one worker
     *
     * @return int<1, max>
     */
    public function workers(int $units, int $bytes): int
    {
        return max(1, min($units, $this->slots, $this->maxWorkers, (int) ceil($bytes / $this->thresholdBytes)));
    }
}
