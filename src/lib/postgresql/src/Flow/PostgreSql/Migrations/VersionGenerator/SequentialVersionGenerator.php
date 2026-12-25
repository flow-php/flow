<?php

declare(strict_types=1);

namespace Flow\PostgreSql\Migrations\VersionGenerator;

use Flow\PostgreSql\Migrations\Repository\MigrationRepository;
use Flow\PostgreSql\Migrations\Store\MigrationStore;
use Flow\PostgreSql\Migrations\Version;
use Flow\PostgreSql\Migrations\VersionGenerator;

use function max;
use function str_pad;

use const STR_PAD_LEFT;

final readonly class SequentialVersionGenerator implements VersionGenerator
{
    public function __construct(
        private MigrationStore $store,
        private MigrationRepository $repository,
        private int $padding = 5,
    ) {}

    public function generate(): Version
    {
        return Version::fromString(str_pad(
            (string) (
                max(
                    (int) (string) $this->store->executedMigrations()->latest()?->version,
                    (int) (string) $this->repository->all()->last()?->version,
                ) + 1
            ),
            $this->padding,
            '0',
            STR_PAD_LEFT,
        ));
    }
}
