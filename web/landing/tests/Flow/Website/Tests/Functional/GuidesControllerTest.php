<?php

declare(strict_types=1);

namespace Flow\Website\Tests\Functional;

use Flow\Website\Kernel;
use Override;
use Symfony\Bundle\FrameworkBundle\Test\WebTestCase;
use Symfony\Component\DomCrawler\Crawler;

use function Flow\Types\DSL\type_string;
use function json_decode;

final class GuidesControllerTest extends WebTestCase
{
    public function test_guide_page(): void
    {
        $client = self::createClient();
        $crawler = $client->request('GET', '/guides/read-large-csv-file-in-php/');

        self::assertResponseIsSuccessful();
        static::assertSame(
            'Read a large CSV file in PHP without running out of memory | Flow PHP',
            $crawler->filter('title')->text(),
        );
        static::assertStringStartsWith(
            'A CSV file bigger than the memory limit ends with "Allowed memory size exhausted".',
            type_string()->assert($crawler->filter('meta[name="description"]')->attr('content')),
        );

        foreach ([
            'nav[aria-label="Breadcrumb"] a[href="/guides/"]',
            'article#documentation-page[data-pagefind-body] h1',
            '[data-pagefind-filter="kind:Guides"]',
            'time[datetime="2026-11-18"]',
            'link[rel="canonical"][href="http://localhost/guides/read-large-csv-file-in-php/"]',
            'meta[property="og:image"][content="http://localhost/images/guides/social/read-large-csv-file-in-php.png"]',
            'meta[name="twitter:image"][content="http://localhost/images/guides/social/read-large-csv-file-in-php.png"]',
            'header nav a[href="/guides/"][aria-current="page"]',
            '[data-guide-examples][data-ph-capture-attribute-link-location="guide_examples"]',
            '[data-guide-related][data-ph-capture-attribute-link-location="guide_related"]',
            'a[href="https://github.com/flow-php/flow/edit/1.x/web/landing/content/guides/read-large-csv-file-in-php.md"]',
        ] as $element) {
            static::assertCount(1, $crawler->filter($element), $element);
        }

        static::assertGreaterThanOrEqual(
            4,
            $crawler->filter('article button[data-clipboard-kind-value="documentation"]')->count(),
        );
        static::assertSame(
            [
                '/guides/read-large-file-from-s3-in-php/',
                '/guides/read-large-json-file-in-php/',
                '/guides/copy-postgresql-table-to-clickhouse-in-php/',
            ],
            $crawler
                ->filter('[data-guide-related] h3 a')
                ->each(static fn(Crawler $link): ?string => $link->attr('href')),
        );
        static::assertSame(
            [
                '/guides/read-large-file-from-s3-in-php/',
                '/guides/read-large-json-file-in-php/',
                '/guides/copy-postgresql-table-to-clickhouse-in-php/',
            ],
            $crawler
                ->filter('[data-guide-related] a[aria-label^="Read the guide: "]')
                ->each(static fn(Crawler $link): ?string => $link->attr('href')),
        );

        static::assertSame(
            [
                [
                    '@context' => 'https://schema.org',
                    '@type' => 'Article',
                    'headline' => 'Read a large CSV file in PHP without running out of memory',
                    'description' => $crawler->filter('meta[name="description"]')->attr('content'),
                    'datePublished' => '2026-11-18',
                    'dateModified' => '2026-11-18',
                    'mainEntityOfPage' => 'http://localhost/guides/read-large-csv-file-in-php/',
                ],
                [
                    '@context' => 'https://schema.org',
                    '@type' => 'BreadcrumbList',
                    'itemListElement' => [
                        [
                            '@type' => 'ListItem',
                            'position' => 1,
                            'name' => 'Guides',
                            'item' => 'http://localhost/guides/',
                        ],
                        [
                            '@type' => 'ListItem',
                            'position' => 2,
                            'name' => 'Read a large CSV file in PHP without running out of memory',
                            'item' => 'http://localhost/guides/read-large-csv-file-in-php/',
                        ],
                    ],
                ],
            ],
            json_decode(
                $crawler->filter('script[type="application/ld+json"]')->text(),
                true,
                flags: JSON_THROW_ON_ERROR,
            ),
        );
    }

    public function test_guide_page_links_the_examples_it_uses(): void
    {
        $client = self::createClient();
        $crawler = $client->request('GET', '/guides/read-large-csv-file-in-php/');

        self::assertResponseIsSuccessful();
        static::assertSame(
            [
                '/reading/csv/',
                '/aggregations/group_by/group_by_sum/',
                '/transformations/sort/',
                '/writing/csv/',
                '/reading/corrupted_records_routing/',
            ],
            $crawler->filter('[data-guide-examples] a')->each(static fn(Crawler $link): ?string => $link->attr('href')),
        );
    }

    public function test_guide_page_without_examples_has_no_examples_block(): void
    {
        $client = self::createClient();
        $crawler = $client->request('GET', '/guides/parse-sql-query-in-php/');

        self::assertResponseIsSuccessful();
        static::assertCount(0, $crawler->filter('[data-guide-examples]'));
    }

    public function test_guide_page_links_the_work_shop_listing_it_names(): void
    {
        $client = self::createClient();
        $crawler = $client->request('GET', '/guides/stream-large-csv-download-in-symfony/');

        self::assertResponseIsSuccessful();
        $link = $crawler->filter('[data-ph-capture-attribute-link-location="guide_work_shop"] a');
        static::assertCount(1, $link);
        static::assertSame('/work-shop/blueprints/symfony-backoffice/', $link->attr('href'));
        static::assertStringContainsString('See this working in a Symfony app', $link->text());
        static::assertStringContainsString('Exports that stream CSV, JSON and XML', $link->text());
        static::assertSame('Regular price $59', $link->filter('del')->text());
        static::assertStringContainsString('$41.30', $link->text());
        static::assertCount(1, $crawler->filter('[data-work-shop-link] .holiday-gift'));
    }

    public function test_guide_page_without_a_work_shop_listing_has_no_link_block(): void
    {
        $client = self::createClient();
        $crawler = $client->request('GET', '/guides/parse-sql-query-in-php/');

        self::assertResponseIsSuccessful();
        static::assertCount(0, $crawler->filter('[data-work-shop-link]'));
    }

    public function test_hub_lists_guides_by_group(): void
    {
        $client = self::createClient();
        $crawler = $client->request('GET', '/guides/');

        self::assertResponseIsSuccessful();
        static::assertSame(
            'Data processing in PHP: guides with code that runs | Flow PHP',
            $crawler->filter('title')->text(),
        );
        static::assertSame('Data processing in PHP', $crawler->filter('main h1')->text());
        static::assertSame(
            ['Observe 12', 'Import 5', 'Read 5', 'Export 2', 'Write 2', 'Parse 1', 'Search 1'],
            $crawler
                ->filter('[data-tag-filter-actions] button')
                ->each(static fn(Crawler $action): string => $action->text()),
        );
        static::assertSame(
            [
                'copy-postgresql-table-to-clickhouse-in-php',
                'import-csv-file-in-symfony-with-messenger',
                'distributed-tracing-in-php',
            ],
            $crawler
                ->filter('[data-tag-filter-card]')
                ->slice(0, 3)
                ->each(static fn(Crawler $card): ?string => $card->attr('data-tag-filter-card')),
        );
        static::assertSame(
            'Import a CSV file into MySQL or PostgreSQL in PHP, with upsert',
            $crawler->filter('[data-guide-featured] h2')->text(),
        );
        static::assertSame(
            '624Mb 98Mb Sorting a million rows',
            $crawler->filter('[data-tag-filter-card="read-large-csv-file-in-php"] [data-guide-proof]')->text(),
        );
        static::assertCount(
            0,
            $crawler->filter('[data-tag-filter-card="import-data-from-rest-api-in-php"] [data-guide-proof]'),
        );
        static::assertSame(
            'Read a large CSV file in PHP without running out of memory',
            $crawler->filter('main a[href="/guides/read-large-csv-file-in-php/"]')->text(),
        );
    }

    public function test_sitemap_lists_guides(): void
    {
        $client = self::createClient();
        $client->request('GET', '/sitemap.guides.xml');

        self::assertResponseIsSuccessful();
        static::assertStringContainsString(
            '/guides/read-large-csv-file-in-php/</loc>',
            type_string()->assert($client->getResponse()->getContent()),
        );
    }

    public function test_unknown_guide_is_not_found(): void
    {
        self::createClient()->request('GET', '/guides/does-not-exist/');

        self::assertResponseStatusCodeSame(404);
    }

    #[Override]
    protected static function getKernelClass(): string
    {
        return Kernel::class;
    }
}
