<?php

declare(strict_types=1);

namespace Flow\Documentation\Tests\Double\Shape;

final class Counters
{
    public const int BASE = 1;

    public const int ALIAS = self::BASE;

    public const int SHIFTED = 1 << 2;

    public static int $instances = 0;

    /** Total processed rows. */
    public int $rows = 0;
}
