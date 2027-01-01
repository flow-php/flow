<?php

declare(strict_types=1);

namespace Flow\ETL\Runtime\Exchange;

use SensitiveParameter;

final readonly class PlainCipher implements Cipher
{
    public function decrypt(string $cipher, string $context): string
    {
        return $cipher;
    }

    public function protects(): bool
    {
        return false;
    }

    public function encrypt(#[SensitiveParameter] string $plain, string $context): string
    {
        return $plain;
    }
}
