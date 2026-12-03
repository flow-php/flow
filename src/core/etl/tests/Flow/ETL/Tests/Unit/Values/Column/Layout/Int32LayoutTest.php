<?php

declare(strict_types=1);

namespace Flow\ETL\Tests\Unit\Values\Column\Layout;

use Flow\ETL\Foundation\Exception\InvalidArgumentException;
use Flow\ETL\Values\Column\Layout\Buffers;
use Flow\ETL\Values\Column\Layout\Int32Layout;
use PHPUnit\Framework\TestCase;

use function array_map;
use function bin2hex;

final class Int32LayoutTest extends TestCase
{
    public function test_encodes_nulls_as_zero(): void
    {
        static::assertSame(
            ['fdffffff0000000001000000'],
            array_map(bin2hex(...), new Int32Layout()->encode([-3, null, 1])),
        );
    }

    public function test_round_trips_signed_values(): void
    {
        $layout = new Int32Layout();
        $values = [-2_147_483_648, null, 2_147_483_647, -3, 0];

        static::assertSame($values, $layout->decode(new Buffers($layout->encode($values)), 5, [
            true,
            false,
            true,
            true,
            true,
        ]));
        static::assertSame([], $layout->decode(new Buffers(['']), 0, []));
    }

    public function test_refuses_a_wrong_length(): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessageIsOrContains('Int32 values buffer of 3 bytes, expected 4 for 1 rows');

        new Int32Layout()->decode(new Buffers(["\0\0\0"]), 1, [true]);
    }

    public function test_refuses_a_wrong_length_for_two_rows(): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessageIsOrContains('Int32 values buffer of 3 bytes, expected 8 for 2 rows');

        new Int32Layout()->decode(new Buffers(["\0\0\0"]), 2, [true, true]);
    }
}
