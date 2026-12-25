<?php

declare(strict_types=1);

namespace Flow\ClickHouse\Migrations\Repository;

use Flow\ClickHouse\Migrations\Migration;
use Flow\ClickHouse\Migrations\Rollback;
use Flow\ClickHouse\Migrations\Version;

final readonly class AvailableMigration
{
    public function __construct(
        public Version $version,
        public string $name,
        public Migration $migration,
        public ?Rollback $rollback,
    ) {}
}
