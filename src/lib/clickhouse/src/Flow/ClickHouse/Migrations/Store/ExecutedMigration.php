<?php

declare(strict_types=1);

namespace Flow\ClickHouse\Migrations\Store;

use DateTimeImmutable;
use Flow\ClickHouse\Migrations\Direction;
use Flow\ClickHouse\Migrations\Version;

final readonly class ExecutedMigration
{
    /**
     * @param 'executed'|'failed'|'reverted'|'started' $state
     */
    private function __construct(
        public Version $version,
        public string $state,
        public Direction $direction,
        public DateTimeImmutable $executedAt,
        public ?int $executionTimeMs,
        public int $statements,
        public ?string $error,
    ) {}

    public static function executed(
        Version $version,
        DateTimeImmutable $at,
        int $executionTimeMs,
        int $statements,
    ): self {
        return new self($version, 'executed', Direction::UP, $at, $executionTimeMs, $statements, null);
    }

    public static function failed(
        Direction $direction,
        Version $version,
        DateTimeImmutable $at,
        int $executionTimeMs,
        int $statements,
        string $error,
    ): self {
        return new self($version, 'failed', $direction, $at, $executionTimeMs, $statements, $error);
    }

    public static function reverted(
        Version $version,
        DateTimeImmutable $at,
        int $executionTimeMs,
        int $statements,
    ): self {
        return new self($version, 'reverted', Direction::DOWN, $at, $executionTimeMs, $statements, null);
    }

    public static function started(Direction $direction, Version $version, DateTimeImmutable $at): self
    {
        return new self($version, 'started', $direction, $at, null, 0, null);
    }
}
