<?php

declare(strict_types=1);

namespace Flow\ETL\Tests\Unit\Values\Column\Layout;

use Flow\ETL\Foundation\Exception\InvalidArgumentException;
use Flow\ETL\Values\Column\Layout\Buffers;
use Flow\ETL\Values\Column\Layout\FixedBinary16Layout;
use PHPUnit\Framework\TestCase;

use function str_repeat;

final class FixedBinary16LayoutTest extends TestCase
{
    public function test_a_null_slot_is_sixteen_zero_bytes(): void
    {
        static::assertSame(
            [str_repeat('a', 16) . str_repeat("\0", 16)],
            new FixedBinary16Layout()->encode([str_repeat('a', 16), null]),
        );
    }

    public function test_round_trips(): void
    {
        $layout = new FixedBinary16Layout();
        $values = [str_repeat('a', 16), null, str_repeat('b', 16)];

        static::assertSame($values, $layout->decode(new Buffers($layout->encode($values)), 3, [true, false, true]));
        static::assertSame([], $layout->decode(new Buffers(['']), 0, []));
    }

    public function test_refuses_a_wrong_length(): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessageIsOrContains('FixedBinary16 values buffer of 15 bytes, expected 16 for 1 rows');

        new FixedBinary16Layout()->decode(new Buffers([str_repeat('a', 15)]), 1, [true]);
    }

    public function test_refuses_a_wrong_length_for_two_rows(): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessageIsOrContains('FixedBinary16 values buffer of 15 bytes, expected 32 for 2 rows');

        new FixedBinary16Layout()->decode(new Buffers([str_repeat('a', 15)]), 2, [true, true]);
    }
}
