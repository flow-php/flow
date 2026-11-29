<?php

declare(strict_types=1);

namespace Flow\ETL\Tests\Unit\API\Pipe;

use Flow\ETL\Tests\FlowTestCase;

use function Flow\ETL\DSL\df;
use function Flow\ETL\DSL\display;
use function Flow\ETL\DSL\from_array;

final class DisplayTest extends FlowTestCase
{
    public function test_display_renders_the_rows(): void
    {
        static::assertSame('+---+
| a |
+---+
| 1 |
| 2 |
+---+
2 rows
', display()(df()->read(from_array([['a' => 1], ['a' => 2]]))));
    }

    public function test_display_shows_twenty_rows_by_default(): void
    {
        $output = display()(df()->read(from_array(array_map(static fn(int $a): array => ['a' => $a], range(1, 25)))));

        static::assertStringContainsString('| 20 |', $output);
        static::assertStringNotContainsString('| 21 |', $output);
    }

    public function test_display_truncates_values_at_twenty_characters_by_default(): void
    {
        $output = display()(df()->read(from_array([['s' => 'abcdefghijklmnopqrstuvwxy']])));

        static::assertStringContainsString('abcdefghijklmnopqrst', $output);
        static::assertStringNotContainsString('abcdefghijklmnopqrstu', $output);
    }
}
