<?php

declare(strict_types=1);

namespace Flow\ETL\Tests\Unit\DSL;

use Flow\ETL\Runtime\Launcher\Capacity;
use Flow\ETL\Runtime\Launcher\ProcessLauncher;
use PHPUnit\Framework\TestCase;

use function Flow\ETL\DSL\capacity;
use function Flow\ETL\DSL\process_launcher;

final class DSLTest extends TestCase
{
    public function test_capacity_builds_the_value(): void
    {
        static::assertEquals(new Capacity(3, 1 << 20, 2 << 20, 5), capacity(3, 1 << 20, 2 << 20, 5));
        static::assertEquals(new Capacity(), capacity());
        static::assertSame(128 << 20, capacity()->splitBytes);
    }

    public function test_process_launcher_builds_a_launcher_with_the_capacity(): void
    {
        $launcher = process_launcher(capacity(2));

        static::assertInstanceOf(ProcessLauncher::class, $launcher);
        static::assertSame(2, $launcher->capacity()->slots);
    }
}
