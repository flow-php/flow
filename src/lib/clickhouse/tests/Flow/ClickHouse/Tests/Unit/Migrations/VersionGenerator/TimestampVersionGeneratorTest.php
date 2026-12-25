<?php

declare(strict_types=1);

namespace Flow\ClickHouse\Tests\Unit\Migrations\VersionGenerator;

use Flow\ClickHouse\Migrations\VersionGenerator\TimestampVersionGenerator;
use PHPUnit\Framework\Attributes\TestWith;
use PHPUnit\Framework\TestCase;

final class TimestampVersionGeneratorTest extends TestCase
{
    public function test_the_default_format(): void
    {
        static::assertMatchesRegularExpression('/^\d{14}$/', (string) new TimestampVersionGenerator()->generate());
    }

    #[TestWith(['Ymd_His', '/^\d{8}_\d{6}$/'])]
    #[TestWith(['Ymd', '/^\d{8}$/'])]
    public function test_an_own_format(string $format, string $pattern): void
    {
        static::assertMatchesRegularExpression($pattern, (string) new TimestampVersionGenerator($format)->generate());
    }
}
