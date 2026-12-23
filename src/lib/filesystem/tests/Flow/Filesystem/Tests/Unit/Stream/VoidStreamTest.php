<?php

declare(strict_types=1);

namespace Flow\Filesystem\Tests\Unit\Stream;

use Flow\Filesystem\Exception\RuntimeException;
use Flow\Filesystem\Stream\VoidStream;
use PHPUnit\Framework\TestCase;

use function Flow\Filesystem\DSL\path;

final class VoidStreamTest extends TestCase
{
    public function test_version_is_refused(): void
    {
        $this->expectException(RuntimeException::class);
        $this->expectExceptionMessageIsOrContains(
            'memory://void.bin has no version, its filesystem does not support replace()',
        );

        new VoidStream(path('memory://void.bin'))->version();
    }
}
