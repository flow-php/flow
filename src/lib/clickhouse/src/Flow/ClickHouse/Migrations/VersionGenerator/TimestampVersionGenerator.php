<?php

declare(strict_types=1);

namespace Flow\ClickHouse\Migrations\VersionGenerator;

use Flow\ClickHouse\Exception\MigrationException;
use Flow\ClickHouse\Migrations\Version;
use Flow\ClickHouse\Migrations\VersionGenerator;

use function date;

final readonly class TimestampVersionGenerator implements VersionGenerator
{
    public function __construct(
        private string $format = 'YmdHis',
    ) {}

    /**
     * @throws MigrationException
     */
    public function generate(): Version
    {
        return Version::fromString(date($this->format));
    }
}
