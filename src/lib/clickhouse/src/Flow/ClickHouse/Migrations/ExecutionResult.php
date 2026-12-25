<?php

declare(strict_types=1);

namespace Flow\ClickHouse\Migrations;

use Throwable;

final readonly class ExecutionResult
{
    /**
     * @param list<string> $statements finished ones, or all of a dry run
     */
    public function __construct(
        public Version $version,
        public Direction $direction,
        public int $executionTimeMs,
        public array $statements,
        public ?Throwable $error,
    ) {}

    public function isSuccessful(): bool
    {
        return $this->error === null;
    }
}
