<?php

declare(strict_types=1);

namespace Flow\ETL\Runtime\Exchange;

use Flow\ETL\Foundation\Describe\Description;
use Flow\ETL\Foundation\Exception\InvalidArgumentException;
use Flow\ETL\Foundation\Exception\RuntimeException;
use Flow\ETL\Runtime\Task\Task;

interface Exchange
{
    public function address(): string;

    public function claim(int $workerPid): ?Claim;

    public function claimedBy(int $index): ?int;

    public function close(): void;

    public function closed(): bool;

    public function complete(int $index, string $envelope): void;

    public function context(): Description;

    public function destroy(): void;

    /**
     * @throws InvalidArgumentException on an index already published or not the next one from 0, or a sensitive task
     *                                  the cipher does not protect
     */
    public function publish(Task $task): void;

    /**
     * @throws RuntimeException when the report cannot replace the previous one
     */
    public function report(int $workerPid, string $envelope): void;

    /**
     * @return array<int, string> the last report of each worker, by pid; a report that cannot be read is left out
     */
    public function reports(): array;

    public function result(int $index): ?string;
}
