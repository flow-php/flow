<?php

declare(strict_types=1);

namespace Flow\ClickHouse\Tests\Unit\Sql;

use Flow\ClickHouse\Sql\StringLiteral;
use PHPUnit\Framework\Attributes\TestWith;
use PHPUnit\Framework\TestCase;

final class StringLiteralTest extends TestCase
{
    #[TestWith(['', "''"])]
    #[TestWith(["it's \\ here", "'it\\'s \\\\ here'"])]
    #[TestWith(["\n\t\r\0\x08\x0C é", "'\\n\\t\\r\\0\\b\\f é'"])]
    #[TestWith(['a\nb', "'a\\\\nb'"])]
    #[TestWith(["\0" . '1', "'\\01'"])]
    public function test_a_text_and_its_literal(string $text, string $literal): void
    {
        static::assertSame($literal, StringLiteral::of($text));
        static::assertSame($text, StringLiteral::textOf($literal));
    }
}
