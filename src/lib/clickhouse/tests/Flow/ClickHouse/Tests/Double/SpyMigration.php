<?php

declare(strict_types=1);

namespace Flow\ClickHouse\Tests\Double;

use Flow\ClickHouse\Migrations\Migration;
use Flow\ClickHouse\Migrations\MigrationContext;

final class SpyMigration implements Migration
{
    public bool $migrateCalled = false;

    public function migrate(MigrationContext $context): void
    {
        $this->migrateCalled = true;
    }
}
