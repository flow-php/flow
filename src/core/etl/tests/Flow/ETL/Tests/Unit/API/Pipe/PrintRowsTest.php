<?php

declare(strict_types=1);

namespace Flow\ETL\Tests\Unit\API\Pipe;

use Flow\ETL\Tests\FlowTestCase;

use function Flow\ETL\DSL\df;
use function Flow\ETL\DSL\from_array;
use function Flow\ETL\DSL\print_rows;

final class PrintRowsTest extends FlowTestCase
{
    public function test_print_rows_prints_the_rows(): void
    {
        $this->expectOutputString('+---+
| a |
+---+
| 1 |
| 2 |
+---+
2 rows
');

        print_rows()(df()->read(from_array([['a' => 1], ['a' => 2]])));
    }

    public function test_print_rows_prints_twenty_rows_by_default(): void
    {
        $this->expectOutputRegex('/^(?![\s\S]*\| 21 \|)[\s\S]*\| 20 \|/');

        print_rows()(df()->read(from_array(array_map(static fn(int $a): array => ['a' => $a], range(1, 25)))));
    }

    public function test_print_rows_truncates_values_at_twenty_characters_by_default(): void
    {
        $this->expectOutputRegex('/^(?![\s\S]*abcdefghijklmnopqrstu)[\s\S]*abcdefghijklmnopqrst/');

        print_rows()(df()->read(from_array([['s' => 'abcdefghijklmnopqrstuvwxy']])));
    }
}
