<?php

declare(strict_types=1);

namespace Flow\ClickHouse\Migrations;

interface Migration
{
    public function migrate(MigrationContext $context): void;
}
