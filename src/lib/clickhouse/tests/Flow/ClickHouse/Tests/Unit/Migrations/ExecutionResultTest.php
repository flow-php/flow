<?php

declare(strict_types=1);

namespace Flow\ClickHouse\Tests\Unit\Migrations;

use Flow\ClickHouse\Migrations\Direction;
use Flow\ClickHouse\Migrations\ExecutionResult;
use Flow\ClickHouse\Migrations\Version;
use PHPUnit\Framework\TestCase;
use RuntimeException;

final class ExecutionResultTest extends TestCase
{
    public function test_is_successful(): void
    {
        $version = Version::fromString('1');

        static::assertTrue(new ExecutionResult($version, Direction::UP, 1, ['DROP TABLE a'], null)->isSuccessful());
        static::assertFalse(
            new ExecutionResult($version, Direction::DOWN, 1, [], new RuntimeException('error'))->isSuccessful(),
        );
    }
}
