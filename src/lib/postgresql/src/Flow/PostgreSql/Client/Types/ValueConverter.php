<?php

declare(strict_types=1);

namespace Flow\PostgreSql\Client\Types;

/**
 * Converts PHP values to PostgreSQL format for parameter binding.
 */
interface ValueConverter
{
    /**
     * @return list<string> type names, as in pg_type.typname
     */
    public function supportedTypeNames(): array;

    /**
     * Convert a PHP value to PostgreSQL format for binding.
     *
     * @return null|string The value as a string for pg_query_params, or null for NULL values
     */
    public function toDatabase(mixed $value): ?string;
}
