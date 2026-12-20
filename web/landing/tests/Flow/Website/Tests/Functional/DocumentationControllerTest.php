<?php

declare(strict_types=1);

namespace Flow\Website\Tests\Functional;

use Flow\Website\Kernel;
use Override;
use Symfony\Bundle\FrameworkBundle\Test\WebTestCase;

final class DocumentationControllerTest extends WebTestCase
{
    public function test_existing_documentation_page_is_rendered(): void
    {
        $client = self::createClient();
        $client->request('GET', '/documentation/quick-start/');

        self::assertResponseIsSuccessful();
    }

    public function test_missing_documentation_page_returns_not_found(): void
    {
        $client = self::createClient();
        $client->request(
            'GET',
            '/documentation/components/bridges/symfony-telemetry-bundle/components/prism-twig.min.js/',
        );

        self::assertResponseStatusCodeSame(404);
    }

    public function test_removed_documentation_example_route_returns_not_found(): void
    {
        self::createClient()->request('GET', '/documentation/example/caching/cache/');

        self::assertResponseStatusCodeSame(404);
    }

    #[Override]
    protected static function getKernelClass(): string
    {
        return Kernel::class;
    }
}
