<?php

declare(strict_types=1);

final class ClickHouse
{
    public const int DATE_AS_STRINGS = 4;

    public const int FIXEDSTRING_BINARY = 128;

    public const int UUID_WITH_DASHES = 64;

    /**
     * @param array<string, mixed> $connectParams
     *
     * @throws ClickHouseException
     */
    public function __construct(array $connectParams) {}

    /**
     * @param array<string, mixed> $params
     * @param array<string, mixed> $settings
     *
     * @throws ClickHouseException
     */
    public function execute(string $sql, array $params = [], string $query_id = '', array $settings = []): bool {}

    /**
     * @return array{rows_read: int, bytes_read: int, written_rows: int, written_bytes: int, query_id: string}
     */
    public function getStatistics(): array {}

    /**
     * @param list<string> $columns
     * @param list<array<array-key, mixed>> $values
     * @param array<string, mixed> $settings
     *
     * @throws ClickHouseException
     */
    public function insert(
        string $table,
        array $columns,
        array $values,
        string $query_id = '',
        array $settings = [],
    ): bool {}

    /**
     * @param list<array<array-key, mixed>> $values
     *
     * @throws ClickHouseException
     */
    public function write(array $values): bool {}

    /**
     * @throws ClickHouseException
     */
    public function writeEnd(): bool {}

    /**
     * @param list<string> $columns
     * @param array<string, mixed> $settings
     *
     * @throws ClickHouseException
     */
    public function writeStart(string $table, array $columns, string $query_id = '', array $settings = []): bool {}

    /**
     * @param array<string, mixed> $params
     * @param array<string, mixed> $settings
     *
     * @throws ClickHouseException
     *
     * @return list<array<string, mixed>> the form of the fetch modes that are no FETCH_ mode
     */
    public function select(
        string $sql,
        array $params = [],
        int $fetch_mode = 0,
        string $query_id = '',
        array $settings = [],
    ): mixed {}

    /**
     * @param callable(array<string, mixed>): bool $callback
     * @param array<string, mixed> $params
     * @param array<string, mixed> $settings
     *
     * @throws ClickHouseException
     */
    public function selectStreamCallback(
        string $sql,
        callable $callback,
        array $params = [],
        string $query_id = '',
        array $settings = [],
        int $fetch_mode = 0,
    ): bool {}

    /**
     * @param array<string, mixed> $settings
     */
    public function setSettings(array $settings): static {}
}

class ClickHouseException extends Exception
{
    public function getServerCode(): int {}
}
