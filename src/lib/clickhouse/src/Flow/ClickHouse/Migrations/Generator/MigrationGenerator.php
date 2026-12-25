<?php

declare(strict_types=1);

namespace Flow\ClickHouse\Migrations\Generator;

use Flow\ClickHouse\Exception\MigrationException;

interface MigrationGenerator
{
    /**
     * @throws MigrationException
     */
    public function generateDataMigration(?string $name = null): GeneratedMigration;

    /**
     * @param list<string> $upSql
     * @param null|list<string> $downSql null: no rollback
     *
     * @throws MigrationException
     */
    public function generateSchemaMigration(?string $name, array $upSql, ?array $downSql = null): GeneratedMigration;
}
