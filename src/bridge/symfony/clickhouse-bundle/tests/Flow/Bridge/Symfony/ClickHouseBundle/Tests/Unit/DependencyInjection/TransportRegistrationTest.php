<?php

declare(strict_types=1);

namespace Flow\Bridge\Symfony\ClickHouseBundle\Tests\Unit\DependencyInjection;

use Flow\Bridge\Symfony\ClickHouseBundle\Tests\Context\ConfigurationContext;
use Flow\ClickHouse\Client\ClickHouseExtensionTransport;
use Flow\ClickHouse\Client\CurlTransport;
use PHPUnit\Framework\Attributes\RequiresPhpExtension;
use PHPUnit\Framework\Attributes\TestWith;
use PHPUnit\Framework\TestCase;
use Symfony\Bundle\WebProfilerBundle\WebProfilerBundle;
use Symfony\Component\DependencyInjection\Definition;
use Symfony\Component\DependencyInjection\Exception\LogicException;

use function extension_loaded;
use function Flow\Types\DSL\type_instance_of;

final class TransportRegistrationTest extends TestCase
{
    public function test_curl_is_the_transport_of_a_connection_and_of_its_database_commands(): void
    {
        $container = new ConfigurationContext()->load([
            'connections' => ['default' => ['dsn' => 'http://localhost']],
        ]);

        static::assertSame(
            CurlTransport::class,
            $container->getDefinition('flow.clickhouse.default.transport')->getClass(),
        );
        static::assertSame(
            CurlTransport::class,
            type_instance_of(Definition::class)
                ->assert($container->getDefinition('flow.clickhouse.default.system_client')->getArgument(0))
                ->getClass(),
        );
    }

    #[RequiresPhpExtension('clickhouse')]
    public function test_extension_is_the_transport_of_a_connection_and_of_its_database_commands(): void
    {
        $container = new ConfigurationContext()->load(
            ['connections' => ['default' => ['dsn' => 'clickhouse://localhost', 'transport' => 'extension']]],
            debug: true,
            bundles: [WebProfilerBundle::class],
        );

        static::assertSame(
            ClickHouseExtensionTransport::class,
            $container->getDefinition('flow.clickhouse.default.transport')->getClass(),
        );
        static::assertSame(
            ClickHouseExtensionTransport::class,
            type_instance_of(Definition::class)
                ->assert($container->getDefinition('flow.clickhouse.default.system_client')->getArgument(0))
                ->getClass(),
        );
        static::assertFalse($container->hasDefinition('flow.clickhouse.default.curl_options'));
        static::assertSame(
            ['flow.clickhouse.default.transport', null, 0],
            $container->getDefinition('flow.clickhouse.default.transport.profiler')->getDecoratedService(),
        );
    }

    public function test_extension_transport_without_the_extension_stops_the_container_build(): void
    {
        if (extension_loaded('clickhouse')) {
            static::markTestSkipped('The clickhouse extension is loaded.');
        }

        $this->expectException(LogicException::class);
        $this->expectExceptionMessageIsOrContains(
            'The connection "reports" has "transport: extension", but the PHP extension "clickhouse" is not loaded. Install it with: pie install iliaal/php_clickhouse, or set "transport: curl".',
        );

        new ConfigurationContext()->load([
            'connections' => [
                'default' => ['dsn' => 'http://localhost'],
                'reports' => ['dsn' => 'clickhouse://localhost', 'transport' => 'extension'],
            ],
        ]);
    }

    #[TestWith([
        'http://localhost:8123/shop',
        'extension',
        'The connection "reports" has "transport: extension", but its DSN starts with http://. Write the DSN with clickhouse:// or clickhouses:// and the native port, or set "transport: curl".',
    ])]
    #[TestWith([
        'clickhouses://localhost/shop',
        'curl',
        'The connection "reports" has "transport: curl", but its DSN starts with clickhouses://. Write the DSN with http:// or https:// and the HTTP port, or set "transport: extension".',
    ])]
    public function test_a_dsn_of_the_other_protocol_stops_the_container_build(
        string $dsn,
        string $transport,
        string $message,
    ): void {
        $this->expectException(LogicException::class);
        $this->expectExceptionMessageIsOrContains($message);

        new ConfigurationContext()->load([
            'connections' => ['reports' => ['dsn' => $dsn, 'transport' => $transport]],
        ]);
    }
}
