<?php

declare(strict_types=1);

namespace Flow\ClickHouse\Tests\Unit\Migrations;

use Flow\ClickHouse\Exception\MigrationException;
use Flow\ClickHouse\Migrations\MigrationContext;
use Flow\ClickHouse\Tests\Double\ScriptedTransport;
use PHPUnit\Framework\TestCase;
use stdClass;

use function Flow\ClickHouse\DSL\clickhouse_client;

final class MigrationContextTest extends TestCase
{
    public function test_attribute(): void
    {
        $service = new stdClass();
        $context = new MigrationContext(clickhouse_client(new ScriptedTransport()), [
            'service' => $service,
            'nothing' => null,
        ]);

        static::assertTrue($context->hasAttribute('service'));
        static::assertSame($service, $context->attribute('service'));
        static::assertTrue($context->hasAttribute('nothing'));
        static::assertNull($context->attribute('nothing'));
    }

    public function test_attribute_that_does_not_exist(): void
    {
        $context = new MigrationContext(clickhouse_client(new ScriptedTransport()));

        static::assertFalse($context->hasAttribute('service'));

        $this->expectExceptionObject(new MigrationException('Migration context attribute "service" not found.'));

        $context->attribute('service');
    }

    public function test_default_attributes(): void
    {
        $client = clickhouse_client(new ScriptedTransport());
        $context = new MigrationContext($client);

        static::assertSame($client, $context->client);
        static::assertSame([], $context->attributes);
    }
}
