<?php

declare(strict_types=1);

namespace Flow\ClickHouse\Tests\Unit\Client;

use InvalidArgumentException;
use PHPUnit\Framework\Attributes\TestWith;
use PHPUnit\Framework\TestCase;

use function extension_loaded;
use function Flow\ClickHouse\DSL\clickhouse_connection_dsn;
use function Flow\ClickHouse\DSL\clickhouse_extension_transport;
use function Flow\ClickHouse\DSL\clickhouse_native_connection_params;

final class ClickHouseExtensionTransportTest extends TestCase
{
    public function test_a_missing_extension_is_refused_before_any_connection(): void
    {
        if (extension_loaded('clickhouse')) {
            static::markTestSkipped('The clickhouse extension is loaded.');
        }

        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessageIs(
            'The PHP extension "clickhouse" is not loaded. Install it with: pie install iliaal/php_clickhouse, or use clickhouse_curl_transport().',
        );

        clickhouse_extension_transport(clickhouse_native_connection_params('flow', '127.0.0.1', port: 1));
    }

    #[TestWith(['http://localhost:8123/flow', 'http'])]
    #[TestWith(['https://localhost/flow', 'https'])]
    public function test_http_parameters_are_refused_before_any_connection(string $dsn, string $scheme): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessageIs(
            "The connection has the scheme {$scheme}://, which is HTTP. The extension transport speaks the native protocol. Use clickhouse_curl_transport() for it, or build the connection for the native protocol: clickhouse_native_connection_params(), or a DSN with clickhouse:// or clickhouses:// and the native port.",
        );

        clickhouse_extension_transport(clickhouse_connection_dsn($dsn));
    }
}
