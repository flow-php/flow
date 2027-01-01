<?php

declare(strict_types=1);

namespace Flow\Website\Tests\Functional;

use Flow\Website\Kernel;
use Override;
use Symfony\Bundle\FrameworkBundle\Test\WebTestCase;
use Symfony\Component\DomCrawler\Crawler;
use Twig\Environment;

use function Flow\Types\DSL\type_instance_of;
use function Flow\Types\DSL\type_string;
use function preg_replace;
use function str_contains;

final class HomeControllerTest extends WebTestCase
{
    public function test_homepage_analytics_and_search_markup(): void
    {
        $client = self::createClient();
        $crawler = $client->request('GET', '/');

        self::assertResponseIsSuccessful();

        foreach ([
            'head script[src="/posthog.js"]',
            'header nav[aria-label="Primary"] a[href="/guides/"]',
            'nav#mobile-nav a[href="/guides/"]',
            'footer a[href="/guides/"]',
            '#search-modal[popover][data-site-search-bundle-path-value="/pagefind/"]',
            '#search-modal input[type="search"][data-site-search-target="input"]',
            '#search-modal [role="tablist"][data-site-search-target="tabs"]',
            '#search-modal [role="listbox"][data-site-search-target="results"]',
            '#search-modal [data-site-search-target="footer"]',
            'header button.h-10[popovertarget="search-modal"][aria-label="Search"]',
            'header[data-ph-capture-attribute-link-location="header"]',
            'nav#mobile-nav[data-ph-capture-attribute-link-location="header"]',
            'footer[data-ph-capture-attribute-link-location="footer"]',
            'section[data-ph-capture-attribute-link-location="hero"]',
            'section a[href="/playground/"][data-ph-capture-attribute-cta="hero_playground"]',
            'section a[href="/documentation/"][data-ph-capture-attribute-cta="hero_docs"]',
            'a[href="/playground/"][data-ph-capture-attribute-cta="home_playground"]',
            'a[href="/documentation/"][data-ph-capture-attribute-cta="home_docs"]',
            '[data-ph-capture-attribute-link-location="hero"] a[href="https://packagist.org/packages/flow-php/etl"][target="_blank"][rel="noopener"]',
            'footer li a[href="https://packagist.org/packages/flow-php/etl"][target="_blank"][rel="noopener"]',
        ] as $element) {
            static::assertCount(1, $crawler->filter($element), $element);
        }

        static::assertCount(0, $crawler->filter('link[href^="/pagefind/pagefind-"]'));
    }

    public function test_homepage_has_playground_link(): void
    {
        $client = self::createClient();
        $crawler = $client->request('GET', '/');

        self::assertResponseIsSuccessful();
        $link = $crawler->filter('a[href="/playground/"]');
        static::assertGreaterThan(0, $link->count());
    }

    public function test_homepage_returns_200(): void
    {
        $client = self::createClient();
        $client->request('GET', '/');

        self::assertResponseIsSuccessful();
    }

    public function test_homepage_shows_parallel_processing(): void
    {
        $client = self::createClient();
        $crawler = $client->request('GET', '/');

        self::assertResponseIsSuccessful();

        $section = $crawler->filter('section#performance');
        static::assertCount(1, $section);
        static::assertCount(1, $section->filter('[data-controller="parallel-pipeline"] canvas[role="img"]'));
        static::assertCount(1, $section->filter('button[aria-label="Add a worker"]'));
        static::assertStringContainsString('Available since Flow 0.51.0.', $section->text());
        static::assertCount(1, $section->filter('button[aria-label="Remove a worker"]'));
        static::assertStringContainsString(
            'process_launcher(capacity(slots: 4))',
            $section->filter('.code-sample-code')->text(),
        );

        $client->click($section->filter('a[data-ph-capture-attribute-cta="home_parallel"]')->link());

        self::assertResponseIsSuccessful();
    }

    public function test_header_and_footer_link_to_the_examples_hub(): void
    {
        $client = self::createClient();
        $crawler = $client->request('GET', '/');

        self::assertResponseIsSuccessful();
        static::assertGreaterThan(0, $crawler->filter('header a[href="/examples/"]')->count());
        static::assertGreaterThan(0, $crawler->filter('footer a[href="/examples/"]')->count());
    }

    public function test_not_found_page_links_to_docs_examples_and_search(): void
    {
        $client = self::createClient();
        $crawler = $client->request('GET', '/404.html');

        self::assertResponseIsSuccessful();
        static::assertGreaterThan(0, $crawler->filter('main a[href="/documentation/"]')->count());
        static::assertGreaterThan(0, $crawler->filter('main a[href="/examples/"]')->count());
        static::assertGreaterThan(0, $crawler->filter('main button[popovertarget="search-modal"]')->count());
        static::assertCount(1, $crawler
            ->filter('script')
            ->reduce(static fn(Crawler $script): bool => str_contains(
                $script->text(),
                "window.posthog?.capture('site:not_found_view')",
            )));
        static::assertSame(1, $crawler->filter('meta[name="robots"][content="noindex"]')->count());
    }

    public function test_posthog_loader(): void
    {
        $client = self::createClient();
        $client->request('GET', '/posthog.js');

        self::assertResponseIsSuccessful();
        self::assertResponseHeaderSame('Content-Type', 'text/javascript; charset=UTF-8');
        static::assertSame('', $client->getResponse()->getContent());

        $loader = type_instance_of(Environment::class)
            ->assert(self::getContainer()->get(Environment::class))
            ->render('main/posthog.js.twig', [
                'posthog_key' => 'phc_test',
                'posthog_api_host' => 'api.test',
                'posthog_ui_host' => 'ui.test',
            ]);

        static::assertStringContainsString('/static/array.js', $loader);
        static::assertStringContainsString(
            "posthog.init('phc_test', { api_host: 'api.test', ui_host: 'ui.test', defaults: '2026-01-30', cookieless_mode: 'always' })",
            type_string()->assert(preg_replace('/\s+/', ' ', $loader)),
        );
    }

    public function test_sponsor_page_sends_sponsors_to_the_work_shop(): void
    {
        $client = self::createClient();
        $crawler = $client->request('GET', '/sponsor/');

        self::assertResponseIsSuccessful();

        $text = $crawler->filter('main')->text();
        // Sponsoring funds maintenance, it never buys or gates anything - the page must say so.
        static::assertStringContainsString('going to stay open source', $text);
        static::assertStringContainsString('even the smallest help', $text);

        static::assertGreaterThan(0, $crawler->filter('main a[href="/work-shop/#sponsoring"]')->count());
        // Sponsoring moved from GitHub Sponsors to the Work-Shop.
        static::assertSame(0, $crawler->filter('main a[href^="https://github.com/sponsors"]')->count());

        // Buying a blueprint supports the project too, so the page promotes it.
        static::assertStringContainsString('Support by learning', $text);
        static::assertGreaterThan(0, $crawler->filter('main a[href="/work-shop/#blueprints"]')->count());
    }

    #[Override]
    protected static function getKernelClass(): string
    {
        return Kernel::class;
    }
}
