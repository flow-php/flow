<?php

declare(strict_types=1);

namespace Flow\Bridge\Symfony\TelemetryBundle\Tests\Fixtures\Doctrine;

use Doctrine\DBAL\Driver\Connection;
use Doctrine\DBAL\Driver\Result;
use Doctrine\DBAL\Driver\Statement;
use LogicException;
use stdClass;

final readonly class ConnectionStub implements Connection
{
    public function __construct(
        private Result $queryResult,
        private int $affectedRows,
    ) {}

    public function beginTransaction(): void {}

    public function commit(): void {}

    public function exec(string $sql): int
    {
        return $this->affectedRows;
    }

    public function getNativeConnection(): object
    {
        return new stdClass();
    }

    public function getServerVersion(): string
    {
        return '8.0.0';
    }

    public function lastInsertId(): int
    {
        return 0;
    }

    public function prepare(string $sql): Statement
    {
        throw new LogicException('ConnectionStub does not prepare statements.');
    }

    public function query(string $sql): Result
    {
        return $this->queryResult;
    }

    public function quote(string $value): string
    {
        return $value;
    }

    public function rollBack(): void {}
}
