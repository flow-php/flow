<?php

declare(strict_types=1);

namespace Flow\ClickHouse\Tests\Unit\Client;

use InvalidArgumentException;
use PHPUnit\Framework\TestCase;

use function Flow\ClickHouse\DSL\clickhouse_curl_options;

use const CURL_HTTP_VERSION_1_1;
use const CURLOPT_CAINFO;
use const CURLOPT_CONNECTTIMEOUT_MS;
use const CURLOPT_ENCODING;
use const CURLOPT_HTTP_VERSION;
use const CURLOPT_HTTPHEADER;
use const CURLOPT_POST;
use const CURLOPT_POSTFIELDS;
use const CURLOPT_PROXY;
use const CURLOPT_SSL_VERIFYHOST;
use const CURLOPT_SSL_VERIFYPEER;
use const CURLOPT_SSLCERT;
use const CURLOPT_SSLKEY;
use const CURLOPT_TCP_KEEPALIVE;
use const CURLOPT_TIMEOUT_MS;
use const CURLOPT_URL;

final class CurlOptionsTest extends TestCase
{
    public function test_all_options_together(): void
    {
        static::assertSame(
            [
                CURLOPT_URL => 'https://localhost:8443/',
                CURLOPT_POST => true,
                CURLOPT_POSTFIELDS => 'SELECT 1',
                CURLOPT_HTTPHEADER => ['X-ClickHouse-User: flow'],
                CURLOPT_HTTP_VERSION => CURL_HTTP_VERSION_1_1,
                CURLOPT_TCP_KEEPALIVE => true,
                CURLOPT_CONNECTTIMEOUT_MS => 500,
                CURLOPT_TIMEOUT_MS => 2000,
                CURLOPT_SSL_VERIFYPEER => false,
                CURLOPT_SSL_VERIFYHOST => 0,
                CURLOPT_SSLCERT => '/path/to/cert.pem',
                CURLOPT_SSLKEY => '/path/to/key.pem',
                CURLOPT_CAINFO => '/path/to/ca.crt',
                CURLOPT_PROXY => 'http://proxy:8080',
                CURLOPT_ENCODING => '',
            ],
            clickhouse_curl_options()
                ->withConnectTimeout(500)
                ->withTimeout(2000)
                ->withSslVerification(false, false)
                ->withSslCertificate('/path/to/cert.pem', '/path/to/key.pem')
                ->withCaInfo('/path/to/ca.crt')
                ->withProxy('http://proxy:8080')
                ->withCompression()
                ->toCurlOptions('https://localhost:8443/', 'SELECT 1', ['X-ClickHouse-User: flow']),
        );
    }

    public function test_default_options(): void
    {
        static::assertSame(
            [
                CURLOPT_URL => 'http://localhost:8123/',
                CURLOPT_POST => true,
                CURLOPT_POSTFIELDS => 'SELECT 1',
                CURLOPT_HTTPHEADER => ['X-ClickHouse-User: flow'],
                CURLOPT_HTTP_VERSION => CURL_HTTP_VERSION_1_1,
                CURLOPT_TCP_KEEPALIVE => true,
                CURLOPT_CONNECTTIMEOUT_MS => 5000,
                CURLOPT_TIMEOUT_MS => 0,
                CURLOPT_SSL_VERIFYPEER => true,
                CURLOPT_SSL_VERIFYHOST => 2,
            ],
            clickhouse_curl_options()->toCurlOptions('http://localhost:8123/', 'SELECT 1', ['X-ClickHouse-User: flow']),
        );
    }

    public function test_default_timeouts(): void
    {
        static::assertSame(5000, clickhouse_curl_options()->connectTimeoutMs());
        static::assertSame(0, clickhouse_curl_options()->timeoutMs());
    }

    public function test_with_ca_info(): void
    {
        static::assertSame(
            '/path/to/ca-bundle.crt',
            clickhouse_curl_options()
                ->withCaInfo('/path/to/ca-bundle.crt')
                ->toCurlOptions('https://localhost/', '', [])[CURLOPT_CAINFO],
        );
    }

    public function test_with_compression_disabled(): void
    {
        static::assertArrayNotHasKey(CURLOPT_ENCODING, clickhouse_curl_options()
            ->withCompression()
            ->withCompression(false)
            ->toCurlOptions('http://localhost/', '', []));
    }

    public function test_with_connect_timeout(): void
    {
        $options = clickhouse_curl_options()->withConnectTimeout(750);

        static::assertSame(750, $options->connectTimeoutMs());
        static::assertSame(750, $options->toCurlOptions('http://localhost/', '', [])[CURLOPT_CONNECTTIMEOUT_MS]);
    }

    public function test_with_connect_timeout_accepts_zero(): void
    {
        static::assertSame(0, clickhouse_curl_options()->withConnectTimeout(0)->connectTimeoutMs());
    }

    public function test_with_connect_timeout_rejects_negative_value(): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessageIs(
            'The connect timeout is -1 ms, and it cannot be negative. Pass milliseconds, for example 5000 for 5 seconds, or 0 for the default of curl.',
        );

        clickhouse_curl_options()->withConnectTimeout(-1);
    }

    public function test_with_ssl_certificate_without_key(): void
    {
        $curlOptions = clickhouse_curl_options()
            ->withSslCertificate('/path/to/cert.pem', '/path/to/key.pem')
            ->withSslCertificate('/path/to/other.pem')
            ->toCurlOptions('https://localhost/', '', []);

        static::assertSame('/path/to/other.pem', $curlOptions[CURLOPT_SSLCERT]);
        static::assertArrayNotHasKey(CURLOPT_SSLKEY, $curlOptions);
    }

    public function test_with_ssl_verification_of_the_host_only(): void
    {
        $curlOptions = clickhouse_curl_options()
            ->withSslVerification(false)
            ->toCurlOptions('https://localhost/', '', []);

        static::assertFalse($curlOptions[CURLOPT_SSL_VERIFYPEER]);
        static::assertSame(2, $curlOptions[CURLOPT_SSL_VERIFYHOST]);
    }

    public function test_with_timeout(): void
    {
        $options = clickhouse_curl_options()->withTimeout(2500);

        static::assertSame(2500, $options->timeoutMs());
        static::assertSame(2500, $options->toCurlOptions('http://localhost/', '', [])[CURLOPT_TIMEOUT_MS]);
    }

    public function test_with_timeout_accepts_zero(): void
    {
        static::assertSame(0, clickhouse_curl_options()->withTimeout(100)->withTimeout(0)->timeoutMs());
    }

    public function test_with_timeout_rejects_negative_value(): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessageIs(
            'The timeout is -1 ms, and it cannot be negative. Pass milliseconds, for example 5000 for 5 seconds, or 0 for no limit.',
        );

        clickhouse_curl_options()->withTimeout(-1);
    }
}
