<?php

declare(strict_types=1);

namespace Flow\Bridge\Symfony\TelemetryBundle\Tests\Fixtures\Doctrine;

use Doctrine\DBAL\Driver\Result;

final readonly class ResultStub implements Result
{
    public function __construct(
        private int $columnCount,
        private int $rowCount,
    ) {}

    public static function resultSet(int $rowCount): self
    {
        return new self(1, $rowCount);
    }

    public static function affecting(int $rowCount): self
    {
        return new self(0, $rowCount);
    }

    public function columnCount(): int
    {
        return $this->columnCount;
    }

    public function fetchAllAssociative(): array
    {
        return [];
    }

    public function fetchAllNumeric(): array
    {
        return [];
    }

    public function fetchAssociative(): array|false
    {
        return false;
    }

    public function fetchFirstColumn(): array
    {
        return [];
    }

    public function fetchNumeric(): array|false
    {
        return false;
    }

    public function fetchOne(): mixed
    {
        return false;
    }

    public function free(): void {}

    public function rowCount(): int
    {
        return $this->rowCount;
    }
}
