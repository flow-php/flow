<?php

declare(strict_types=1);

namespace Flow\ClickHouse\Migrations;

interface Rollback
{
    public function rollback(MigrationContext $context): void;
}
