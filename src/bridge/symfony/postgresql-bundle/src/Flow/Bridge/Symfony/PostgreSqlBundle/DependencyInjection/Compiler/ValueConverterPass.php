<?php

declare(strict_types=1);

namespace Flow\Bridge\Symfony\PostgreSqlBundle\DependencyInjection\Compiler;

use LogicException;
use Symfony\Component\DependencyInjection\Compiler\CompilerPassInterface;
use Symfony\Component\DependencyInjection\ContainerBuilder;
use Symfony\Component\DependencyInjection\Reference;

use function implode;
use function in_array;
use function sprintf;

final class ValueConverterPass implements CompilerPassInterface
{
    public function process(ContainerBuilder $container): void
    {
        if (!$container->hasParameter('flow.postgresql.connections')) {
            return;
        }

        /** @var list<string> $connections */
        $connections = $container->getParameter('flow.postgresql.connections');

        /** @var array<string, list<array{connection?: string}>> $services */
        $services = $container->findTaggedServiceIds('flow.postgresql.value_converter');

        foreach ($services as $serviceId => $tags) {
            foreach ($tags as $tag) {
                $connection = $tag['connection'] ?? null;

                if ($connection !== null && !in_array($connection, $connections, true)) {
                    throw new LogicException(sprintf(
                        'Service "%s" has the tag "flow.postgresql.value_converter" with the unknown connection "%s". Use one of: %s.',
                        $serviceId,
                        $connection,
                        implode(', ', $connections),
                    ));
                }

                foreach ($connection === null ? $connections : [$connection] as $name) {
                    $container->getDefinition(
                        "flow.postgresql.{$name}.value_converters",
                    )->addMethodCall('register', [new Reference($serviceId)]);
                }
            }
        }
    }
}
