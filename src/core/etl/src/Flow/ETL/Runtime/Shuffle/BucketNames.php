<?php

declare(strict_types=1);

namespace Flow\ETL\Runtime\Shuffle;

final readonly class BucketNames
{
    /**
     * @param non-empty-string $runId
     */
    public function __construct(
        public string $runId,
    ) {}

    /**
     * @return non-empty-string
     */
    public function bounds(): string
    {
        return "range-{$this->runId}-bounds";
    }

    /**
     * @return non-empty-string
     */
    public function broadcast(): string
    {
        return "broadcast-{$this->runId}";
    }

    /**
     * @return non-empty-string
     */
    public function bucket(): string
    {
        return "bucket-{$this->runId}";
    }

    /**
     * @return non-empty-string
     */
    public function range(): string
    {
        return "range-{$this->runId}";
    }

    /**
     * @return non-empty-string
     */
    public function read(): string
    {
        return "read-{$this->runId}";
    }

    /**
     * @return non-empty-string
     */
    public function shuffle(int $side): string
    {
        return "shuffle-{$this->runId}-{$side}";
    }
}
