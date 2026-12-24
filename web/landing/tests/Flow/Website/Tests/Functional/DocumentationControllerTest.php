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

    public function test_page_links_the_work_shop_listing_it_names(): void
    {
        $client = self::createClient();
        $crawler = $client->request('GET', '/documentation/components/bridges/symfony-telemetry-bundle/');

        self::assertResponseIsSuccessful();
        static::assertSame(
            ['/work-shop/blueprints/symfony-backoffice/', '/work-shop/blueprints/symfony-backoffice/'],
            $crawler
                ->filter('[data-ph-capture-attribute-link-location="documentation_work_shop"] a')
                ->extract(['href']),
        );
        static::assertCount(0, $crawler->filter('[data-work-shop-link] :is(del, .holiday-gift)'));
    }

    public function test_page_without_a_work_shop_listing_has_no_link_block(): void
    {
        $client = self::createClient();
        $crawler = $client->request('GET', '/documentation/quick-start/');

        self::assertResponseIsSuccessful();
        static::assertCount(0, $crawler->filter('[data-work-shop-link]'));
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
