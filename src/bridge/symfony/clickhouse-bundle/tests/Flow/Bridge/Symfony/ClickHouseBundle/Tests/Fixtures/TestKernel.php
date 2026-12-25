<?php

declare(strict_types=1);

namespace Flow\Bridge\Symfony\ClickHouseBundle\Tests\Fixtures;

use Closure;
use Flow\Bridge\Symfony\ClickHouseBundle\FlowClickHouseBundle;
use Override;
use Symfony\Component\Config\Loader\LoaderInterface;
use Symfony\Component\DependencyInjection\Compiler\CompilerPassInterface;
use Symfony\Component\DependencyInjection\ContainerBuilder;
use Symfony\Component\HttpKernel\Bundle\BundleInterface;
use Symfony\Component\HttpKernel\Kernel;

use function bin2hex;
use function dirname;
use function random_bytes;
use function str_starts_with;

final class TestKernel extends Kernel implements CompilerPassInterface
{
    /** @var null|Closure(ContainerBuilder): void */
    private readonly ?Closure $configurator;

    private readonly string $testId;

    /**
     * @param array<string, mixed> $config of flow_clickhouse
     * @param null|callable(ContainerBuilder): void $configurator
     * @param list<BundleInterface> $otherBundles registered after the ClickHouse bundle
     */
    public function __construct(
        private readonly array $config,
        ?callable $configurator = null,
        private readonly array $otherBundles = [],
    ) {
        $this->configurator = $configurator === null ? null : $configurator(...);
        $this->testId = bin2hex(random_bytes(8));

        parent::__construct('test', false);
    }

    #[Override]
    public function getCacheDir(): string
    {
        return dirname(__DIR__, 7) . '/var/tests/kernel/' . $this->testId . '/cache';
    }

    #[Override]
    public function getLogDir(): string
    {
        return dirname(__DIR__, 7) . '/var/tests/kernel/' . $this->testId . '/log';
    }

    #[Override]
    public function getProjectDir(): string
    {
        return dirname(__DIR__);
    }

    /** makes the services readable in a test, because Symfony removes private ones */
    public function process(ContainerBuilder $container): void
    {
        foreach ($container->getDefinitions() as $id => $definition) {
            if (str_starts_with($id, 'flow.clickhouse') || str_starts_with($id, 'test.')) {
                $definition->setPublic(true);
            }
        }

        foreach ($container->getAliases() as $id => $alias) {
            if (str_starts_with($id, 'Flow\\ClickHouse\\')) {
                $alias->setPublic(true);
            }
        }
    }

    public function registerBundles(): iterable
    {
        yield new FlowClickHouseBundle();

        yield from $this->otherBundles;
    }

    public function registerContainerConfiguration(LoaderInterface $loader): void
    {
        $loader->load(function (ContainerBuilder $container): void {
            $container->loadFromExtension('flow_clickhouse', $this->config);

            if ($this->configurator !== null) {
                ($this->configurator)($container);
            }
        });
    }
}
