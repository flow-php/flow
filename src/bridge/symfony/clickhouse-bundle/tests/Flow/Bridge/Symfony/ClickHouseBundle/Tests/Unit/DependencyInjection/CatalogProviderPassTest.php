<?php

declare(strict_types=1);

namespace Flow\Bridge\Symfony\ClickHouseBundle\Tests\Unit\DependencyInjection;

use Flow\Bridge\Symfony\ClickHouseBundle\DependencyInjection\Compiler\CatalogProviderPass;
use PHPUnit\Framework\TestCase;
use Symfony\Component\DependencyInjection\ContainerBuilder;

final class CatalogProviderPassTest extends TestCase
{
    public function test_container_without_the_bundle_configuration_stays_unchanged(): void
    {
        $container = new ContainerBuilder();
        $definitions = $container->getDefinitions();

        new CatalogProviderPass()->process($container);

        static::assertSame($definitions, $container->getDefinitions());
        static::assertFalse($container->hasParameter('flow.clickhouse.connections'));
    }
}
