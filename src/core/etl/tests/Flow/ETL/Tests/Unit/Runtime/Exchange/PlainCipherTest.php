<?php

declare(strict_types=1);

namespace Flow\ETL\Tests\Unit\Runtime\Exchange;

use Flow\ETL\Runtime\Exchange\PlainCipher;
use PHPUnit\Framework\TestCase;

final class PlainCipherTest extends TestCase
{
    public function test_it_is_the_identity(): void
    {
        static::assertSame('plain', new PlainCipher()->encrypt('plain', 'tasks/0'));
        static::assertSame('plain', new PlainCipher()->decrypt('plain', 'tasks/0'));
    }

    public function test_protects_says_whether_the_plaintext_is_hidden(): void
    {
        static::assertFalse(new PlainCipher()->protects());
    }
}
