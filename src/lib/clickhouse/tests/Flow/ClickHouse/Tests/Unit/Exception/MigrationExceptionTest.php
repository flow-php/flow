<?php

declare(strict_types=1);

namespace Flow\ClickHouse\Tests\Unit\Exception;

use Flow\ClickHouse\Exception\MigrationException;
use Flow\ClickHouse\Migrations\Version;
use PHPUnit\Framework\TestCase;

final class MigrationExceptionTest extends TestCase
{
    public function test_a_version_with_an_underscore(): void
    {
        static::assertSame(
            'Migration version "2027_01" has "_". The directory name separates the version from the name at the first "_". Use a version format without "_", for example "YmdHis".',
            MigrationException::versionWithUnderscore(Version::fromString('2027_01'))->getMessage(),
        );
    }
}
