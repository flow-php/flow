<?php

declare(strict_types=1);

namespace Flow\Bridge\Symfony\PostgreSqlBundle\Tests\Unit\DependencyInjection;

use Flow\Bridge\Symfony\PostgreSqlBundle\DependencyInjection\Compiler\ValueConverterPass;
use Flow\Bridge\Symfony\PostgreSqlBundle\Tests\Fixtures\CitextConverter;
use Flow\PostgreSql\Client\Types\ValueConverters;
use LogicException;
use PHPUnit\Framework\TestCase;
use Symfony\Component\DependencyInjection\ContainerBuilder;
use Symfony\Component\DependencyInjection\Reference;

final class ValueConverterPassTest extends TestCase
{
    public function test_a_container_without_the_bundle_configuration_stays_unchanged(): void
    {
        $container = new ContainerBuilder();
        $container->register('app.citext', CitextConverter::class)->addTag('flow.postgresql.value_converter');
        $definitions = $container->getDefinitions();

        new ValueConverterPass()->process($container);

        static::assertSame($definitions, $container->getDefinitions());
    }

    public function test_a_tag_without_a_connection_registers_the_converter_on_every_connection(): void
    {
        $container = new ContainerBuilder();
        $container->setParameter('flow.postgresql.connections', ['default', 'reporting']);
        $container->register('flow.postgresql.default.value_converters', ValueConverters::class);
        $container->register('flow.postgresql.reporting.value_converters', ValueConverters::class);
        $container->register('app.citext', CitextConverter::class)->addTag('flow.postgresql.value_converter');

        new ValueConverterPass()->process($container);

        foreach (['default', 'reporting'] as $name) {
            static::assertEquals(
                [['register', [new Reference('app.citext')]]],
                $container->getDefinition("flow.postgresql.{$name}.value_converters")->getMethodCalls(),
            );
        }
    }

    public function test_each_tag_with_a_connection_registers_the_converter_on_that_connection(): void
    {
        $container = new ContainerBuilder();
        $container->setParameter('flow.postgresql.connections', ['default', 'reporting', 'analytics']);
        $container->register('flow.postgresql.default.value_converters', ValueConverters::class);
        $container->register('flow.postgresql.reporting.value_converters', ValueConverters::class);
        $container->register('flow.postgresql.analytics.value_converters', ValueConverters::class);
        $container
            ->register('app.citext', CitextConverter::class)
            ->addTag('flow.postgresql.value_converter', ['connection' => 'reporting'])
            ->addTag('flow.postgresql.value_converter', ['connection' => 'analytics']);

        new ValueConverterPass()->process($container);

        $register = [['register', [new Reference('app.citext')]]];

        static::assertSame([], $container->getDefinition('flow.postgresql.default.value_converters')->getMethodCalls());
        static::assertEquals(
            $register,
            $container->getDefinition('flow.postgresql.reporting.value_converters')->getMethodCalls(),
        );
        static::assertEquals(
            $register,
            $container->getDefinition('flow.postgresql.analytics.value_converters')->getMethodCalls(),
        );
    }

    public function test_an_unknown_connection_is_refused(): void
    {
        $container = new ContainerBuilder();
        $container->setParameter('flow.postgresql.connections', ['default', 'reporting']);
        $container->register('app.citext', CitextConverter::class)->addTag('flow.postgresql.value_converter', [
            'connection' => 'reports',
        ]);

        $this->expectException(LogicException::class);
        $this->expectExceptionMessageIs(
            'Service "app.citext" has the tag "flow.postgresql.value_converter" with the unknown connection "reports". Use one of: default, reporting.',
        );

        new ValueConverterPass()->process($container);
    }
}
