<?php

declare(strict_types=1);

namespace Flow\ClickHouse\Tests\Double;

use Flow\ClickHouse\Migrations\Generator\GeneratedMigration;
use Flow\ClickHouse\Migrations\Generator\MigrationGenerator;
use Flow\ClickHouse\Migrations\Version;
use Flow\Filesystem\Path;

final class SpyMigrationGenerator implements MigrationGenerator
{
    /** @var list<array{name: null|string, up: list<string>, down: null|list<string>}> */
    public array $schemaMigrations = [];

    public function __construct(
        private readonly Version $version,
    ) {}

    public function generateDataMigration(?string $name = null): GeneratedMigration
    {
        return new GeneratedMigration($this->version, Path::from('/spy/migration.php'), null);
    }

    public function generateSchemaMigration(?string $name, array $upSql, ?array $downSql = null): GeneratedMigration
    {
        $this->schemaMigrations[] = ['name' => $name, 'up' => $upSql, 'down' => $downSql];

        return new GeneratedMigration(
            $this->version,
            Path::from('/spy/migration.php'),
            $downSql === null ? null : Path::from('/spy/rollback.php'),
        );
    }
}
