<?php

declare(strict_types=1);

namespace Flow\ClickHouse\Tests\Unit\Migrations;

use Flow\ClickHouse\Exception\MigrationException;
use Flow\ClickHouse\Migrations\Version;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\Attributes\TestWith;
use PHPUnit\Framework\TestCase;

use function str_repeat;

final class VersionTest extends TestCase
{
    /**
     * @return iterable<string, array{string}>
     */
    public static function invalid_versions(): iterable
    {
        yield 'empty' => [''];
        yield 'dash' => ['version-1'];
        yield 'dot' => ['1.0'];
        yield 'line break at the end' => ["1\n"];
        yield '256 characters' => [str_repeat('1', 256)];
    }

    /**
     * @return iterable<string, array{string}>
     */
    public static function valid_versions(): iterable
    {
        yield 'timestamp' => ['20270104120000'];
        yield 'number with zeros' => ['00001'];
        yield 'letters and digits' => ['abc123DEF'];
        yield 'underscore' => ['2027_0104'];
        yield '255 characters' => [str_repeat('1', 255)];
    }

    public function test_equals(): void
    {
        static::assertTrue(Version::fromString('0001')->equals(Version::fromString('0001')));
        static::assertFalse(Version::fromString('0001')->equals(Version::fromString('1')));
    }

    #[DataProvider('invalid_versions')]
    public function test_invalid_version(string $version): void
    {
        $this->expectExceptionObject(
            new MigrationException(
                'Invalid migration version format: "'
                . $version
                . '". Expected non-empty alphanumeric string (max 255 chars).',
            ),
        );

        Version::fromString($version);
    }

    #[TestWith(['20270104120000', '20270103120000', true])]
    #[TestWith(['20270103120000', '20270104120000', false])]
    #[TestWith(['20270104120000', '20270104120000', false])]
    #[TestWith(['10', '9', true])]
    #[TestWith(['100000', '99999', true])]
    #[TestWith(['99999', '100000', false])]
    #[TestWith(['20270104120000', '100000', true])]
    #[TestWith(['100000000000000000000000000000000002', '100000000000000000000000000000000001', true])]
    #[TestWith(['00010', '9', true])]
    #[TestWith(['1', '01', true])]
    #[TestWith(['01', '1', false])]
    #[TestWith(['1a', '9', true])]
    #[TestWith(['10', '1a', false])]
    #[TestWith(['b1', 'a2', true])]
    public function test_is_after(string $version, string $other, bool $expected): void
    {
        static::assertSame($expected, Version::fromString($version)->isAfter(Version::fromString($other)));
    }

    #[DataProvider('valid_versions')]
    public function test_valid_version(string $version): void
    {
        static::assertSame($version, (string) Version::fromString($version));
    }
}
