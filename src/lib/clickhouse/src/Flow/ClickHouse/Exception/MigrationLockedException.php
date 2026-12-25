<?php

declare(strict_types=1);

namespace Flow\ClickHouse\Exception;

use function sprintf;

final class MigrationLockedException extends MigrationException
{
    public static function heldBy(string $name, ?string $holder): self
    {
        return new self(
            $holder === null
                ? sprintf(
                    'Another process holds the migration lock "%s". Run the command again when it finishes.',
                    $name,
                )
                : 'Another process holds the migration lock: ' . $holder,
        );
    }
}
