<?php

declare(strict_types=1);

namespace Flow\ETL\Tests\Unit\Values\Column\Layout;

use Flow\ETL\Foundation\Exception\InvalidArgumentException;
use Flow\ETL\Values\Column\Layout\Buffers;
use PHPUnit\Framework\TestCase;

final class BuffersTest extends TestCase
{
    public function test_hands_out_buffers_in_order(): void
    {
        $buffers = new Buffers(['a', 'b']);

        static::assertSame(2, $buffers->remaining());
        static::assertSame('a', $buffers->next());
        static::assertSame(1, $buffers->remaining());
        static::assertSame('b', $buffers->next());
        static::assertSame(0, $buffers->remaining());
    }

    public function test_refuses_when_exhausted(): void
    {
        $buffers = new Buffers(['a']);
        $buffers->next();

        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessageIsOrContains('Column buffers exhausted');

        $buffers->next();
    }
}
