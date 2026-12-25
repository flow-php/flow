<?php

declare(strict_types=1);

namespace Flow\ClickHouse\Migrations;

use DateTimeImmutable;

final readonly class MigrationStatus
{
    /**
     * @param null|string $error of a failed version, null for a version that started and has no end
     * @param null|Direction $direction of the row that gives the state, null for a pending version
     */
    public function __construct(
        public Version $version,
        public string $name,
        public MigrationState $state,
        public ?DateTimeImmutable $executedAt,
        public ?int $executionTimeMs = null,
        public ?string $error = null,
        public ?Direction $direction = null,
    ) {}
}
