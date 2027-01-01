<?php

declare(strict_types=1);

namespace Flow\ETL\Runtime\Exchange;

use Flow\ETL\Foundation\Exception\InvalidArgumentException;
use Flow\ETL\Foundation\Exception\RuntimeException;
use SensitiveParameter;
use Throwable;

use function getenv;
use function random_bytes;
use function sodium_base642bin;
use function sodium_bin2base64;
use function sodium_crypto_aead_xchacha20poly1305_ietf_decrypt;
use function sodium_crypto_aead_xchacha20poly1305_ietf_encrypt;
use function strlen;
use function substr;

use const SODIUM_BASE64_VARIANT_URLSAFE_NO_PADDING;
use const SODIUM_CRYPTO_AEAD_XCHACHA20POLY1305_IETF_ABYTES;
use const SODIUM_CRYPTO_AEAD_XCHACHA20POLY1305_IETF_KEYBYTES;
use const SODIUM_CRYPTO_AEAD_XCHACHA20POLY1305_IETF_NPUBBYTES;

final readonly class SodiumCipher implements Cipher
{
    public const string ENVIRONMENT = 'FLOW_EXCHANGE_KEY';

    /**
     * @throws InvalidArgumentException
     */
    public function __construct(
        #[SensitiveParameter]
        private string $key,
    ) {
        if (strlen($key) !== SODIUM_CRYPTO_AEAD_XCHACHA20POLY1305_IETF_KEYBYTES) {
            throw new InvalidArgumentException('Exchange key must be 32 bytes');
        }
    }

    /**
     * @throws InvalidArgumentException when the variable is set but is not a 32-byte base64url key
     */
    public static function fromEnvironment(): ?self
    {
        $value = getenv(self::ENVIRONMENT);

        if ($value === false || $value === '') {
            return null;
        }

        try {
            $key = sodium_base642bin($value, SODIUM_BASE64_VARIANT_URLSAFE_NO_PADDING);
        } catch (Throwable) {
            throw new InvalidArgumentException(self::ENVIRONMENT . ' must be 32 bytes, base64url without padding');
        }

        if (strlen($key) !== SODIUM_CRYPTO_AEAD_XCHACHA20POLY1305_IETF_KEYBYTES) {
            throw new InvalidArgumentException(self::ENVIRONMENT . ' must be 32 bytes, base64url without padding');
        }

        return new self($key);
    }

    public static function generate(): self
    {
        return new self(random_bytes(SODIUM_CRYPTO_AEAD_XCHACHA20POLY1305_IETF_KEYBYTES));
    }

    public function decrypt(string $cipher, string $context): string
    {
        if (
            strlen($cipher)
            < (SODIUM_CRYPTO_AEAD_XCHACHA20POLY1305_IETF_NPUBBYTES + SODIUM_CRYPTO_AEAD_XCHACHA20POLY1305_IETF_ABYTES)
        ) {
            throw new RuntimeException('Exchange message was tampered with or the key differs');
        }

        $plain = sodium_crypto_aead_xchacha20poly1305_ietf_decrypt(
            substr($cipher, SODIUM_CRYPTO_AEAD_XCHACHA20POLY1305_IETF_NPUBBYTES),
            $context,
            substr($cipher, 0, SODIUM_CRYPTO_AEAD_XCHACHA20POLY1305_IETF_NPUBBYTES),
            $this->key,
        );

        if ($plain === false) {
            throw new RuntimeException('Exchange message was tampered with or the key differs');
        }

        return $plain;
    }

    public function protects(): bool
    {
        return true;
    }

    public function encrypt(#[SensitiveParameter] string $plain, string $context): string
    {
        $nonce = random_bytes(SODIUM_CRYPTO_AEAD_XCHACHA20POLY1305_IETF_NPUBBYTES);

        return $nonce . sodium_crypto_aead_xchacha20poly1305_ietf_encrypt($plain, $context, $nonce, $this->key);
    }

    public function environmentValue(): string
    {
        return sodium_bin2base64($this->key, SODIUM_BASE64_VARIANT_URLSAFE_NO_PADDING);
    }
}
