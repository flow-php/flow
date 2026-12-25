<?php

declare(strict_types=1);

namespace Flow\Bridge\Symfony\ClickHouseBundle\Profiler;

final readonly class RecordedQuery
{
    /**
     * @param array<string, mixed> $parameters by the name of their placeholder
     * @param null|int $rowCount written rows of a write, returned rows of a read, null when unknown
     * @param null|string $caller "file:line" of the application code that sent the query, null when unknown
     * @param bool $parametersTruncated the parameters are not the sent ones: they were dropped, or a value is stored as text
     * @param bool $statementTruncated the statement was cut to limit the memory, so it cannot run any more
     */
    public function __construct(
        public string $sql,
        public array $parameters,
        public float $durationMs,
        public ?int $rowCount,
        public bool $failed,
        public ?string $error,
        public string $connection = 'default',
        public ?string $caller = null,
        public bool $parametersTruncated = false,
        public bool $statementTruncated = false,
    ) {}
}
