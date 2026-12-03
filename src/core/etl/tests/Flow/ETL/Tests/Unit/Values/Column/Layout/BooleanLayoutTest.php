<?php

declare(strict_types=1);

namespace Flow\ETL\Tests\Unit\Values\Column\Layout;

use Flow\ETL\Foundation\Exception\InvalidArgumentException;
use Flow\ETL\Values\Column\Layout\BooleanLayout;
use Flow\ETL\Values\Column\Layout\Buffers;
use PHPUnit\Framework\TestCase;

use function array_fill;
use function array_map;
use function bin2hex;

final class BooleanLayoutTest extends TestCase
{
    public function test_packs_bits_lsb_first_with_nulls_as_zero(): void
    {
        static::assertSame(['05'], array_map(bin2hex(...), new BooleanLayout()->encode([true, null, true, false])));
        static::assertSame(['ff01'], array_map(bin2hex(...), new BooleanLayout()->encode(array_fill(0, 9, true))));
        static::assertSame(['ff'], array_map(bin2hex(...), new BooleanLayout()->encode(array_fill(0, 8, true))));
    }

    public function test_round_trips(): void
    {
        $layout = new BooleanLayout();
        $values = [true, null, false, true, true, true, true, true, false];

        static::assertSame($values, $layout->decode(new Buffers($layout->encode($values)), 9, [
            true,
            false,
            true,
            true,
            true,
            true,
            true,
            true,
            true,
        ]));
    }

    public function test_eight_rows_fit_in_one_byte(): void
    {
        static::assertSame(
            array_fill(0, 8, true),
            new BooleanLayout()->decode(new Buffers(["\xFF"]), 8, array_fill(0, 8, true)),
        );
    }

    public function test_refuses_an_empty_buffer_for_eight_rows(): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessageIsOrContains('Boolean values buffer of 0 bytes, expected 1 for 8 rows');

        new BooleanLayout()->decode(new Buffers(['']), 8, array_fill(0, 8, true));
    }

    public function test_refuses_a_short_buffer(): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessageIsOrContains('Boolean values buffer of 1 bytes, expected 2 for 9 rows');

        new BooleanLayout()->decode(new Buffers(["\xFF"]), 9, array_fill(0, 9, true));
    }
}
