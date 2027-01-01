<?php

declare(strict_types=1);

namespace Flow\ETL\Runtime\Exchange;

use Flow\ETL\Foundation\Exception\RuntimeException;
use SensitiveParameter;

interface Cipher
{
    /**
     * @throws RuntimeException on tampered input, a wrong key or a wrong context
     */
    public function decrypt(string $cipher, string $context): string;

    public function protects(): bool;

    /**
     * @param string $context bound into the ciphertext, so it cannot be moved to another address
     */
    public function encrypt(#[SensitiveParameter] string $plain, string $context): string;
}
