<?php

declare(strict_types=1);

namespace Flow\Bridge\Symfony\ClickHouseBundle\Tests\Unit\Connection;

use Flow\Bridge\Symfony\ClickHouseBundle\Connection\ConnectionParametersFactory;
use InvalidArgumentException;
use PHPUnit\Framework\Attributes\TestWith;
use PHPUnit\Framework\TestCase;

use function Flow\ClickHouse\DSL\clickhouse_connection_params;

final class ConnectionParametersFactoryTest extends TestCase
{
    public function test_integer_setting_becomes_a_string(): void
    {
        static::assertSame(
            ['max_execution_time' => '30'],
            ConnectionParametersFactory::create('reports', 'http://localhost', [
                'settings' => ['max_execution_time' => 30],
            ])->settings(),
        );
    }

    public function test_missing_port_stays_null(): void
    {
        static::assertNull(ConnectionParametersFactory::create('reports', 'http://localhost', [
            'port' => null,
        ])->port());
    }

    public function test_null_keeps_the_parts_of_the_dsn(): void
    {
        static::assertEquals(clickhouse_connection_params('shop', 'localhost', 8123, 'app', 'secret', true, [
            'max_threads' => '4',
        ]), ConnectionParametersFactory::create('reports', 'https://app:secret@localhost:8123/shop?max_threads=4', [
            'database' => null,
            'host' => null,
            'port' => null,
            'user' => null,
            'password' => null,
            'database_suffix' => null,
            'settings' => [],
        ]));
    }

    public function test_only_a_dsn(): void
    {
        static::assertEquals(
            clickhouse_connection_params('shop', 'localhost', 8123, 'app', 'secret'),
            ConnectionParametersFactory::create('reports', 'http://app:secret@localhost:8123/shop'),
        );
    }

    public function test_overrides_replace_the_parts_of_the_dsn(): void
    {
        static::assertEquals(
            clickhouse_connection_params('reports', 'clickhouse', 8124, 'reader', 'other'),
            ConnectionParametersFactory::create('reports', 'http://app:secret@localhost:8123/shop', [
                'database' => 'reports',
                'host' => 'clickhouse',
                'port' => 8124,
                'user' => 'reader',
                'password' => 'other',
            ]),
        );
    }

    public function test_error_names_the_connection_and_keeps_the_first_exception(): void
    {
        try {
            ConnectionParametersFactory::create('reports', 'localhost:8123');
            static::fail('A DSN without a scheme was accepted.');
        } catch (InvalidArgumentException $exception) {
            $previous = $exception->getPrevious();

            static::assertInstanceOf(InvalidArgumentException::class, $previous);
            static::assertStringStartsWith('The ClickHouse DSN ', $previous->getMessage());
            static::assertSame('ClickHouse connection "reports": ' . $previous->getMessage(), $exception->getMessage());
        }
    }

    public function test_setting_that_the_client_controls_is_refused(): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessageIs(
            'ClickHouse connection "reports": Setting "readonly" is controlled by the client and cannot be changed.',
        );

        ConnectionParametersFactory::create('reports', 'http://localhost', ['settings' => ['readonly' => 1]]);
    }

    #[TestWith([true, 'bool'])]
    #[TestWith([0.5, 'float'])]
    #[TestWith([null, 'null'])]
    public function test_setting_that_is_no_string_and_no_integer_is_refused(bool|float|null $value, string $type): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessageIs(
            'ClickHouse connection "reports": Setting "async_insert" must be a string or an integer, '
            . $type
            . ' given. Write 1 or 0 for a setting that is on or off.',
        );

        ConnectionParametersFactory::create('reports', 'http://localhost', ['settings' => ['async_insert' => $value]]);
    }

    public function test_settings_win_over_the_dsn_and_keep_its_other_settings(): void
    {
        static::assertSame(
            ['max_threads' => '8', 'log_comment' => 'dsn', 'max_execution_time' => '30'],
            ConnectionParametersFactory::create('reports', 'http://localhost?max_threads=4&log_comment=dsn', [
                'settings' => ['max_threads' => 8, 'max_execution_time' => '30'],
            ])->settings(),
        );
    }

    #[TestWith([null, 'shop_test'])]
    #[TestWith(['reports', 'reports_test'])]
    public function test_suffix_comes_after_the_database(?string $database, string $expected): void
    {
        static::assertSame($expected, ConnectionParametersFactory::create('reports', 'http://localhost/shop', [
            'database' => $database,
            'database_suffix' => '_test',
        ])->database());
    }
}
