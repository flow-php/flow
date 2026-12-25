<?php

declare(strict_types=1);

namespace Flow\Bridge\Symfony\ClickHouseBundle\Tests\Context;

use Flow\Bridge\Symfony\ClickHouseBundle\FlowClickHouseBundle;
use LogicException;
use Symfony\Component\Config\Definition\Processor;
use Symfony\Component\DependencyInjection\ContainerBuilder;
use Symfony\Component\DependencyInjection\Extension\ConfigurationExtensionInterface;

use function Flow\Types\DSL\type_array;

final readonly class ConfigurationContext
{
    /**
     * @param array<string, mixed> $connection
     *
     * @return array<array-key, mixed>
     */
    public function connection(array $connection): array
    {
        return $this->connections(['default' => $connection])['default'];
    }

    /**
     * @param array<string, mixed> $connections
     *
     * @return array<array-key, array<array-key, mixed>>
     */
    public function connections(array $connections): array
    {
        return array_map(
            type_array()->assert(...),
            type_array()->assert($this->process(['connections' => $connections])['connections'] ?? null),
        );
    }

    /**
     * @param array<string, mixed> $config
     * @param list<class-string> $bundles the bundles of the kernel
     */
    public function load(array $config, bool $debug = false, array $bundles = []): ContainerBuilder
    {
        $extension = new FlowClickHouseBundle()->getContainerExtension();

        if ($extension === null) {
            throw new LogicException('FlowClickHouseBundle has no extension.');
        }

        $container = new ContainerBuilder();
        $container->setParameter('kernel.environment', 'test');
        $container->setParameter('kernel.debug', $debug);
        $container->setParameter('kernel.build_dir', '/tmp');
        $container->setParameter('kernel.project_dir', '/tmp');
        $container->setParameter('kernel.bundles', $bundles);
        $extension->load([$config], $container);

        return $container;
    }

    /**
     * @param array<string, mixed> $migrations
     *
     * @return array<array-key, mixed>
     */
    public function migrations(array $migrations): array
    {
        return type_array()->assert(
            $this->process([
                'connections' => ['default' => ['dsn' => 'http://localhost']],
                'migrations' => $migrations,
            ])['migrations'] ?? null,
        );
    }

    /**
     * @param array<string, mixed> $config
     *
     * @return array<array-key, mixed>
     */
    public function process(array $config): array
    {
        $extension = new FlowClickHouseBundle()->getContainerExtension();

        if (!$extension instanceof ConfigurationExtensionInterface) {
            throw new LogicException('FlowClickHouseBundle extension does not expose a configuration tree.');
        }

        $configuration = $extension->getConfiguration([], new ContainerBuilder());

        if ($configuration === null) {
            throw new LogicException('FlowClickHouseBundle extension exposes no configuration tree.');
        }

        return new Processor()->processConfiguration($configuration, [$config]);
    }
}
