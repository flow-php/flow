<?php

declare(strict_types=1);

namespace Flow\ClickHouse\Migrations\Generator;

use Flow\ClickHouse\Migrations\Version;
use Flow\Filesystem\Path;

final readonly class GeneratedMigration
{
    /**
     * @param null|Path $rollback null: no rollback file was written
     */
    public function __construct(
        public Version $version,
        public Path $migration,
        public ?Path $rollback,
    ) {}
}
