<?php

declare(strict_types=1);

namespace Flow\Bridge\Symfony\ClickHouseBundle\DependencyInjection\Compiler;

use Flow\ClickHouse\Schema\Catalog;
use Flow\ClickHouse\Schema\ChainCatalogProvider;
use Symfony\Component\DependencyInjection\Compiler\CompilerPassInterface;
use Symfony\Component\DependencyInjection\ContainerBuilder;
use Symfony\Component\DependencyInjection\Exception\LogicException;
use Symfony\Component\DependencyInjection\Reference;

use function array_keys;
use function array_map;
use function array_unique;
use function array_values;

final class CatalogProviderPass implements CompilerPassInterface
{
    public function process(ContainerBuilder $container): void
    {
        if (!$container->hasParameter('flow.clickhouse.connections')) {
            return;
        }

        /** @var list<string> $serviceIds */
        $serviceIds = $container->getParameter('flow.clickhouse.catalog_provider.service_ids');
        $providers = array_values(array_unique([
            ...array_keys($container->findTaggedServiceIds('flow.clickhouse.catalog_provider')),
            ...$serviceIds,
        ]));

        if ($providers === [] && $container->hasParameter('flow.clickhouse.migrations.connection')) {
            throw new LogicException(
                'No catalog providers found. Register at least one catalog provider using #[AsCatalogProvider] attribute, "flow.clickhouse.catalog_provider" tag, or "catalog_providers" configuration.',
            );
        }

        if ($providers === []) {
            return;
        }

        $container
            ->register('flow.clickhouse.catalog_provider', ChainCatalogProvider::class)
            ->setArguments(array_map(static fn(string $id): Reference => new Reference($id), $providers))
            ->setPublic(true);

        $container
            ->register('flow.clickhouse.catalog', Catalog::class)
            ->setFactory([new Reference('flow.clickhouse.catalog_provider'), 'get'])
            ->setPublic(true);

        /** @var list<string> $connections */
        $connections = $container->getParameter('flow.clickhouse.connections');

        foreach ($connections as $name) {
            $container->getDefinition("flow.clickhouse.{$name}.client")->setArgument(
                3,
                new Reference('flow.clickhouse.catalog'),
            );
        }
    }
}
