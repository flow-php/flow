<?php

declare(strict_types=1);

namespace Flow\ClickHouse\Client;

use BackedEnum;
use DateTimeInterface;
use Flow\ClickHouse\Exception\QueryException;
use InvalidArgumentException;
use Stringable;

/**
 * @type Parameter = null|bool|DateTimeInterface|BackedEnum|Stringable|float|int|string|array<array-key, mixed>
 */
interface Transport
{
    /**
     * @param array<string, Parameter> $parameters
     *
     * @throws InvalidArgumentException
     * @throws QueryException
     *
     * @return list<array{name: string, type: string}>
     */
    public function describe(string $sql, array $parameters = []): array;

    /**
     * @param array<string, Parameter> $parameters
     *
     * @throws InvalidArgumentException
     * @throws QueryException
     */
    public function execute(string $sql, array $parameters = []): QuerySummary;

    /**
     * @param list<string> $columns
     * @param iterable<list<mixed>> $rows
     *
     * @throws InvalidArgumentException
     * @throws QueryException
     */
    public function insert(string $table, array $columns, iterable $rows): QuerySummary;

    /**
     * @throws QueryException for an error of the server, for example a wrong password
     */
    public function isConnected(): bool;

    public function parameters(): ConnectionParameters;

    /**
     * @param array<string, Parameter> $parameters
     * @param list<array{name: string, type: string}> $columns the columns that describe() gave for this statement, so the transport does not ask again
     *
     * @throws InvalidArgumentException
     * @throws QueryException
     */
    public function stream(string $sql, array $parameters = [], array $columns = []): Result;
}
