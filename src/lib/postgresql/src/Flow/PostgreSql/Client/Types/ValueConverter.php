<?php

declare(strict_types=1);

namespace Flow\PostgreSql\Client\Types;

use Flow\Types\Type;

interface ValueConverter
{
    /**
     * @return list<string> type names, as in pg_type.typname
     */
    public function supportedTypeNames(): array;

    /**
     * @return null|string The value as a string for pg_query_params, or null for NULL values
     */
    public function toDatabase(mixed $value): ?string;

    public function fromDatabase(string $value): mixed;

    /**
     * @return Type<mixed>
     */
    public function flowType(): Type;

    /**
     * @return bool true when fromDatabase() returns its argument, so a reader skips the call
     */
    public function keepsText(): bool;
}
