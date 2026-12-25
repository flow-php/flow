<?php

declare(strict_types=1);

namespace Flow\ClickHouse\Tests\Unit\Migrations\VersionGenerator;

use Flow\ClickHouse\Migrations\VersionGenerator\RandomHexVersionGenerator;
use PHPUnit\Framework\TestCase;

final class RandomHexVersionGeneratorTest extends TestCase
{
    public function test_the_default_length(): void
    {
        static::assertMatchesRegularExpression(
            '/^[a-f0-9]{12}$/',
            (string) new RandomHexVersionGenerator()->generate(),
        );
    }

    public function test_an_own_length(): void
    {
        static::assertMatchesRegularExpression(
            '/^[a-f0-9]{8}$/',
            (string) new RandomHexVersionGenerator(8)->generate(),
        );
    }

    public function test_two_versions_differ(): void
    {
        $generator = new RandomHexVersionGenerator();

        static::assertNotSame((string) $generator->generate(), (string) $generator->generate());
    }
}
