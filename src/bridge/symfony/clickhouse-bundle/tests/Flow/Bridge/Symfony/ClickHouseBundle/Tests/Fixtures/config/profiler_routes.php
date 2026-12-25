<?php

declare(strict_types=1);

use Flow\Bridge\Symfony\ClickHouseBundle\Tests\Fixtures\Controller\QueryController;
use Symfony\Component\Routing\Loader\Configurator\RoutingConfigurator;

return static function (RoutingConfigurator $routes): void {
    $routes->import('@WebProfilerBundle/Resources/config/routing/profiler.php')->prefix('/_profiler');
    $routes->import('@WebProfilerBundle/Resources/config/routing/wdt.php')->prefix('/_wdt');
    $routes->add('query', '/query')->controller([QueryController::class, 'run']);
    $routes->add('one_query', '/one-query')->controller([QueryController::class, 'runOne']);
    $routes->add('failing_query', '/failing-query')->controller([QueryController::class, 'runFailing']);
};
