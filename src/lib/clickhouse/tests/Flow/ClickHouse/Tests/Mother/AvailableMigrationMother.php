<?php

declare(strict_types=1);

namespace Flow\ClickHouse\Tests\Mother;

use Flow\ClickHouse\Migrations\MigrationContext;
use Flow\ClickHouse\Migrations\Repository\AvailableMigration;
use Flow\ClickHouse\Migrations\Version;
use Flow\ClickHouse\Tests\Double\CallbackMigration;

final class AvailableMigrationMother
{
    public static function irreversible(string $version): AvailableMigration
    {
        return new AvailableMigration(
            Version::fromString($version),
            'name of ' . $version,
            new CallbackMigration(static function (): void {}),
            null,
        );
    }

    /**
     * @param list<string> $up
     * @param list<string> $down
     */
    public static function withStatements(string $version, array $up = [], array $down = []): AvailableMigration
    {
        return new AvailableMigration(
            Version::fromString($version),
            'name of ' . $version,
            new CallbackMigration(static function (MigrationContext $context) use ($up): void {
                foreach ($up as $statement) {
                    $context->client->execute($statement);
                }
            }),
            new CallbackMigration(static function (MigrationContext $context) use ($down): void {
                foreach ($down as $statement) {
                    $context->client->execute($statement);
                }
            }),
        );
    }
}
