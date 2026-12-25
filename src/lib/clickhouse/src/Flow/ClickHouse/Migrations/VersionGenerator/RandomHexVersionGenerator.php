<?php

declare(strict_types=1);

namespace Flow\ClickHouse\Migrations\VersionGenerator;

use Flow\ClickHouse\Exception\MigrationException;
use Flow\ClickHouse\Migrations\Version;
use Flow\ClickHouse\Migrations\VersionGenerator;

use function bin2hex;
use function ceil;
use function max;
use function random_bytes;

final readonly class RandomHexVersionGenerator implements VersionGenerator
{
    public function __construct(
        private int $length = 12,
    ) {}

    /**
     * @throws MigrationException
     */
    public function generate(): Version
    {
        return Version::fromString(bin2hex(random_bytes(max(1, (int) ceil($this->length / 2)))));
    }
}
