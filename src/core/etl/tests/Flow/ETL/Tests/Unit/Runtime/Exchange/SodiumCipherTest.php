<?php

declare(strict_types=1);

namespace Flow\ETL\Tests\Unit\Runtime\Exchange;

use Flow\ETL\Foundation\Exception\InvalidArgumentException;
use Flow\ETL\Foundation\Exception\RuntimeException;
use Flow\ETL\Runtime\Exchange\SodiumCipher;
use PHPUnit\Framework\TestCase;

use function putenv;
use function str_repeat;

final class SodiumCipherTest extends TestCase
{
    protected function tearDown(): void
    {
        putenv(SodiumCipher::ENVIRONMENT);
    }

    public function test_a_message_round_trips_under_its_context(): void
    {
        $cipher = SodiumCipher::generate();

        static::assertSame('secret', $cipher->decrypt($cipher->encrypt('secret', 'tasks/0'), 'tasks/0'));
        static::assertNotSame($cipher->encrypt('secret', 'tasks/0'), $cipher->encrypt('secret', 'tasks/0'));
    }

    public function test_a_message_shorter_than_its_nonce_is_refused_as_tampered(): void
    {
        $this->expectException(RuntimeException::class);
        $this->expectExceptionMessageIsOrContains('Exchange message was tampered with or the key differs');

        SodiumCipher::generate()->decrypt(str_repeat('x', 10), 'tasks/0');
    }

    public function test_an_empty_message_round_trips(): void
    {
        $cipher = SodiumCipher::generate();

        static::assertSame('', $cipher->decrypt($cipher->encrypt('', 'tasks/0'), 'tasks/0'));
    }

    public function test_a_tampered_byte_is_refused(): void
    {
        $cipher = SodiumCipher::generate();
        $message = $cipher->encrypt('secret', 'tasks/0');
        $message[30] = $message[30] === 'a' ? 'b' : 'a';

        $this->expectException(RuntimeException::class);
        $this->expectExceptionMessageIsOrContains('Exchange message was tampered with or the key differs');

        $cipher->decrypt($message, 'tasks/0');
    }

    public function test_another_context_is_refused(): void
    {
        $cipher = SodiumCipher::generate();

        $this->expectException(RuntimeException::class);

        $cipher->decrypt($cipher->encrypt('secret', 'results/1'), 'results/2');
    }

    public function test_another_key_is_refused(): void
    {
        $this->expectException(RuntimeException::class);

        SodiumCipher::generate()->decrypt(SodiumCipher::generate()->encrypt('secret', 'tasks/0'), 'tasks/0');
    }

    public function test_a_short_message_is_refused(): void
    {
        $this->expectException(RuntimeException::class);

        SodiumCipher::generate()->decrypt('short', 'tasks/0');
    }

    public function test_a_key_that_is_not_32_bytes_is_refused_without_echoing_it(): void
    {
        try {
            new SodiumCipher(str_repeat('k', 31));
            static::fail('expected a refusal');
        } catch (InvalidArgumentException $e) {
            static::assertSame('Exchange key must be 32 bytes', $e->getMessage());
        }
    }

    public function test_the_key_travels_through_the_environment(): void
    {
        $cipher = SodiumCipher::generate();
        putenv(SodiumCipher::ENVIRONMENT . '=' . $cipher->environmentValue());

        $fromEnvironment = SodiumCipher::fromEnvironment();

        static::assertNotNull($fromEnvironment);
        static::assertSame('secret', $fromEnvironment->decrypt($cipher->encrypt('secret', 'tasks/0'), 'tasks/0'));
    }

    public function test_an_unset_or_empty_variable_is_no_key(): void
    {
        putenv(SodiumCipher::ENVIRONMENT);

        static::assertNull(SodiumCipher::fromEnvironment());

        putenv(SodiumCipher::ENVIRONMENT . '=');

        static::assertNull(SodiumCipher::fromEnvironment());
    }

    public function test_a_malformed_variable_is_refused_without_echoing_it(): void
    {
        putenv(SodiumCipher::ENVIRONMENT . '=not-base64!!');

        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessageIsOrContains('FLOW_EXCHANGE_KEY must be 32 bytes, base64url without padding');

        SodiumCipher::fromEnvironment();
    }

    public function test_protects_says_whether_the_plaintext_is_hidden(): void
    {
        static::assertTrue(SodiumCipher::generate()->protects());
    }
}
