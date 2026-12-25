<?php

declare(strict_types=1);

namespace Flow\ClickHouse\Tests\Unit\Schema\Diff;

use Flow\ClickHouse\Schema\Diff\CatalogDiff;
use PHPUnit\Framework\TestCase;

final class CatalogDiffTest extends TestCase
{
    public function test_no_statements(): void
    {
        static::assertTrue(new CatalogDiff([])->isEmpty());
        static::assertSame([], new CatalogDiff([])->generate());
    }

    public function test_statements(): void
    {
        $diff = new CatalogDiff(['DROP TABLE a', 'DROP TABLE b']);

        static::assertFalse($diff->isEmpty());
        static::assertSame(['DROP TABLE a', 'DROP TABLE b'], $diff->generate());
    }
}
