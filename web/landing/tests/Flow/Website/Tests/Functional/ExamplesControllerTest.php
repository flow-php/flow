<?php

declare(strict_types=1);

namespace Flow\Website\Tests\Functional;

use Flow\Website\Kernel;
use Flow\Website\Service\Examples\ExampleMeta;
use Override;
use Symfony\Bundle\FrameworkBundle\Test\WebTestCase;
use Symfony\Component\DomCrawler\Crawler;

use function dirname;
use function Flow\Types\DSL\type_string;
use function json_decode;

final class ExamplesControllerTest extends WebTestCase
{
    public function test_back_to_example_link_exists_on_playground_page(): void
    {
        $client = self::createClient();
        $crawler = $client->request('GET', '/playground/caching/cache/');

        self::assertResponseIsSuccessful();
        $link = $crawler->filter('a:contains("Back to Example")');
        static::assertCount(1, $link);
    }

    public function test_open_in_playground_carries_cta(): void
    {
        $client = self::createClient();
        $crawler = $client->request('GET', '/caching/cache/');

        self::assertResponseIsSuccessful();
        static::assertCount(
            1,
            $crawler->filter(
                'a[href="/playground/caching/cache/"][data-ph-capture-attribute-cta="example_playground"]',
            ),
        );
    }

    public function test_code_is_displayed_on_example_page(): void
    {
        $client = self::createClient();
        $crawler = $client->request('GET', '/caching/cache/');

        self::assertResponseIsSuccessful();
        $code = $crawler->filter('#code-php');
        static::assertCount(1, $code);
        static::assertStringContainsString('<?php', $code->text());
    }

    public function test_examples_hub_marks_examples_active_in_the_header(): void
    {
        $client = self::createClient();
        $crawler = $client->request('GET', '/examples/');

        self::assertResponseIsSuccessful();
        static::assertGreaterThan(0, $crawler->filter('header a[href="/examples/"][aria-current="page"]')->count());
    }

    public function test_topic_root_is_not_found(): void
    {
        self::createClient()->request('GET', '/reading/');

        self::assertResponseStatusCodeSame(404);
    }

    public function test_example_menu_prints_the_label(): void
    {
        $client = self::createClient();
        $crawler = $client->request('GET', '/reading/dbal/limit_offset/');

        self::assertResponseIsSuccessful();
        $menus = $crawler->filter('details.tag-filter-menu');
        $exampleMenu = $menus->reduce(
            static fn(Crawler $menu): bool => $menu->filter('.tag-filter-label')->text() === 'Example',
        );
        $variantMenu = $menus->reduce(
            static fn(Crawler $menu): bool => $menu->filter('.tag-filter-label')->text() === 'Variant',
        );

        static::assertSame('DBAL', $exampleMenu->filter('.tag-filter-selected')->text());
        static::assertSame('DBAL', $exampleMenu->filter('a[aria-current="page"] .tag-filter-option-name')->text());
        static::assertSame('Limit offset', $variantMenu->filter('.tag-filter-selected')->text());
    }

    public function test_topic_menu_selected_text_matches_its_current_item(): void
    {
        $client = self::createClient();
        $crawler = $client->request('GET', '/reading/dbal/limit_offset/');

        self::assertResponseIsSuccessful();
        $topicMenu = $crawler
            ->filter('details.tag-filter-menu')
            ->reduce(static fn(Crawler $menu): bool => $menu->filter('.tag-filter-label')->text() === 'I want to');

        static::assertSame('Read', $topicMenu->filter('.tag-filter-selected')->text());
        static::assertSame('Read', $topicMenu->filter('a[aria-current="page"] .tag-filter-option-name')->text());
        static::assertSame('13', $topicMenu->filter('a[aria-current="page"] .tag-filter-count')->text());
    }

    public function test_example_page_describes_its_breadcrumb_to_search_engines(): void
    {
        $client = self::createClient();

        foreach ([
            '/reading/csv/' => 'Read a CSV file in PHP',
            '/reading/dbal/limit_offset/' => 'Read a database table with LIMIT and OFFSET in PHP',
        ] as $path => $title) {
            $crawler = $client->request('GET', $path);

            self::assertResponseIsSuccessful();
            static::assertSame(
                [
                    '@context' => 'https://schema.org',
                    '@type' => 'BreadcrumbList',
                    'itemListElement' => [
                        [
                            '@type' => 'ListItem',
                            'position' => 1,
                            'name' => 'Examples',
                            'item' => 'http://localhost/examples/',
                        ],
                        [
                            '@type' => 'ListItem',
                            'position' => 2,
                            'name' => $title,
                            'item' => 'http://localhost' . $path,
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
    }

    public function test_example_page_marks_where_its_links_are(): void
    {
        $client = self::createClient();
        $crawler = $client->request('GET', '/transformations/sort/');

        self::assertResponseIsSuccessful();

        foreach ([
            '[data-ph-capture-attribute-link-location="example_menu"] details.tag-filter-menu a',
            '[data-ph-capture-attribute-link-location="example_pager"] a[rel="next"]',
            '[data-ph-capture-attribute-link-location="example_docs"] a',
            '[data-ph-capture-attribute-link-location="example_guides"] a[href="/guides/read-large-csv-file-in-php/"]',
        ] as $link) {
            static::assertGreaterThan(0, $crawler->filter($link)->count(), $link);
        }
    }

    public function test_example_menu_shows_the_icon_of_the_format(): void
    {
        $client = self::createClient();
        $crawler = $client->request('GET', '/reading/dbal/limit_offset/');

        self::assertResponseIsSuccessful();
        $exampleMenu = $crawler
            ->filter('details.tag-filter-menu')
            ->reduce(static fn(Crawler $menu): bool => $menu->filter('.tag-filter-label')->text() === 'Example');

        static::assertCount(2, $exampleMenu->filter('a[href="/reading/csv/#example"] > svg'));
        static::assertCount(1, $exampleMenu->filter('a[href="/reading/array/#example"] > svg'));
    }

    public function test_hub_variant_links_print_the_label_or_the_folder_name(): void
    {
        $client = self::createClient();
        $crawler = $client->request('GET', '/examples/');

        self::assertResponseIsSuccessful();
        static::assertCount(
            1,
            $crawler
                ->filter('[data-tag-filter-card="reading/dbal"] [data-example-variants] a')
                ->reduce(static fn(Crawler $link): bool => $link->text() === 'Limit offset'),
        );
    }

    public function test_examples_hub_counts_actions_and_tags(): void
    {
        $client = self::createClient();
        $crawler = $client->request('GET', '/examples/');

        self::assertResponseIsSuccessful();
        static::assertSame(
            '3',
            $crawler
                ->filter('[data-tag-filter-actions] button[data-tag-filter-tag-param="Join"] [data-tag-filter-count]')
                ->text(),
        );
    }

    public function test_examples_hub_links_variants(): void
    {
        $client = self::createClient();
        $crawler = $client->request('GET', '/examples/');

        self::assertResponseIsSuccessful();
        static::assertCount(
            1,
            $crawler->filter(
                '[data-tag-filter-card="transformations/array"] [data-example-variants] a[href="/transformations/array/expand/#example"]',
            ),
        );
    }

    public function test_examples_hub_lists_every_visible_example(): void
    {
        $client = self::createClient();
        $crawler = $client->request('GET', '/examples/');

        self::assertResponseIsSuccessful();
        static::assertCount(93, $crawler->filter('[data-tag-filter-card]'));
        static::assertSame(
            ExampleMeta::fromDirectory(dirname(__DIR__, 5) . '/content/examples/topics/joins/join')->title,
            $crawler->filter('[data-tag-filter-card="joins/join"] h3')->text(),
        );
        static::assertCount(0, $crawler->filter('[data-tag-filter-target="featured"]'));
    }

    public function test_example_option_page_returns_200(): void
    {
        $client = self::createClient();
        $client->request('GET', '/reading/csv/');

        self::assertResponseIsSuccessful();
        self::assertSelectorExists('a[href*="/playground/"]');
    }

    public function test_example_option_playground_page_returns_200(): void
    {
        $client = self::createClient();
        $client->request('GET', '/playground/reading/csv/');

        self::assertResponseIsSuccessful();
        self::assertSelectorTextContains('h1', 'Playground');
    }

    public function test_example_page_displays_correct_title(): void
    {
        $client = self::createClient();
        $client->request('GET', '/caching/cache/');

        self::assertResponseIsSuccessful();
        self::assertSelectorTextSame(
            'title',
            type_string()->assert(ExampleMeta::fromDirectory(
                dirname(__DIR__, 5) . '/content/examples/topics/caching/cache',
            )->title)
                . ' | Flow PHP',
        );
    }

    public function test_example_page_has_breadcrumb_and_three_menus(): void
    {
        $client = self::createClient();
        $crawler = $client->request('GET', '/transformations/array/expand/');

        self::assertResponseIsSuccessful();
        static::assertCount(1, $crawler->filter('nav[aria-label="Breadcrumb"] a[href="/examples/#Transform"]'));
        static::assertCount(3, $crawler->filter('details.tag-filter-menu'));
        static::assertCount(
            1,
            $crawler
                ->filter('details.tag-filter-menu')
                ->reduce(static fn(Crawler $menu): bool => $menu->filter('.tag-filter-label')->text() === 'Variant')
                ->filter('a[aria-current="page"][href="/transformations/array/expand/#example"]'),
        );
    }

    public function test_example_page_head_uses_the_example_texts(): void
    {
        $meta = ExampleMeta::fromDirectory(dirname(__DIR__, 5) . '/content/examples/topics/joins/join');
        $client = self::createClient();
        $crawler = $client->request('GET', '/joins/join/');

        self::assertResponseIsSuccessful();
        static::assertSame($meta->title, $crawler->filter('main h1')->text());
        static::assertSame(type_string()->assert($meta->title) . ' | Flow PHP', $crawler->filter('title')->text());
        static::assertSame($meta->summary, $crawler->filter('meta[name="description"]')->attr('content'));
    }

    public function test_example_without_options_has_no_variant_menu(): void
    {
        $client = self::createClient();
        $crawler = $client->request('GET', '/joins/join/');

        self::assertResponseIsSuccessful();
        static::assertCount(2, $crawler->filter('details.tag-filter-menu'));
    }

    public function test_option_page_head_uses_the_option_texts(): void
    {
        $meta = ExampleMeta::fromDirectory(
            dirname(__DIR__, 5) . '/content/examples/topics/transformations/array/expand',
        );
        $client = self::createClient();
        $crawler = $client->request('GET', '/transformations/array/expand/');

        self::assertResponseIsSuccessful();
        static::assertSame($meta->title, $crawler->filter('main h1')->text());
        static::assertSame(type_string()->assert($meta->title) . ' | Flow PHP', $crawler->filter('title')->text());
        static::assertSame($meta->summary, $crawler->filter('meta[name="description"]')->attr('content'));
    }

    public function test_example_page_returns_200(): void
    {
        $client = self::createClient();
        $client->request('GET', '/caching/cache/');

        self::assertResponseIsSuccessful();
        self::assertSelectorExists('a[href*="/playground/"]');
    }

    public function test_example_playground_page_returns_200(): void
    {
        $client = self::createClient();
        $client->request('GET', '/playground/caching/cache/');

        self::assertResponseIsSuccessful();
        self::assertSelectorTextContains('h1', 'Playground');
        self::assertSelectorExists('a[href="/caching/cache/"]');
    }

    public function test_options_navigation_shows_on_example_with_options(): void
    {
        $client = self::createClient();
        $crawler = $client->request('GET', '/reading/dbal/limit_offset/');

        self::assertResponseIsSuccessful();
        $variantMenu = $crawler
            ->filter('details.tag-filter-menu')
            ->reduce(static fn(Crawler $menu): bool => $menu->filter('.tag-filter-label')->text() === 'Variant');
        static::assertCount(1, $variantMenu);
        static::assertCount(1, $variantMenu->filter('a[href="/reading/dbal/key_set/#example"]'));
    }

    public function test_example_page_links_the_previous_and_the_next_example_of_the_topic(): void
    {
        $client = self::createClient();
        $crawler = $client->request('GET', '/reading/csv/');

        self::assertResponseIsSuccessful();
        static::assertSame(
            ['/reading/array/', '/reading/json/'],
            $crawler
                ->filter('nav[aria-label="More examples"] a')
                ->each(static fn(Crawler $link): ?string => $link->attr('href')),
        );
        static::assertCount(
            1,
            $crawler->filter('nav[aria-label="More examples"] a[rel="prev"][href="/reading/array/"]'),
        );
        static::assertCount(
            1,
            $crawler->filter('nav[aria-label="More examples"] a[rel="next"][href="/reading/json/"]'),
        );

        $crawler = $client->request('GET', '/reading/array/');

        static::assertCount(0, $crawler->filter('nav[aria-label="More examples"] a[rel="prev"]'));
        static::assertCount(1, $crawler->filter('nav[aria-label="More examples"] a[rel="next"]'));
    }

    public function test_example_page_links_the_guides_that_use_it(): void
    {
        $client = self::createClient();
        $crawler = $client->request('GET', '/transformations/sort/');

        self::assertResponseIsSuccessful();
        static::assertSame(
            [
                '/guides/import-large-excel-file-in-php/',
                '/guides/read-and-write-parquet-files-in-php/',
                '/guides/read-large-csv-file-in-php/',
                '/guides/read-large-json-file-in-php/',
            ],
            $crawler
                ->filterXPath('//aside//section[h2="Guides"]//a')
                ->each(static fn(Crawler $link): ?string => $link->attr('href')),
        );
    }

    public function test_example_option_page_links_the_guides_that_use_it(): void
    {
        $client = self::createClient();
        $crawler = $client->request('GET', '/reading/dbal/key_set/');

        self::assertResponseIsSuccessful();
        static::assertSame(
            [
                '/guides/export-database-to-excel-in-php/',
                '/guides/index-database-table-in-elasticsearch-with-php/',
                '/guides/stream-large-csv-download-in-symfony/',
            ],
            $crawler
                ->filterXPath('//aside//section[h2="Guides"]//a')
                ->each(static fn(Crawler $link): ?string => $link->attr('href')),
        );
    }

    public function test_example_page_without_guides_has_no_guides_section(): void
    {
        $client = self::createClient();
        $crawler = $client->request('GET', '/joins/join/');

        self::assertResponseIsSuccessful();
        static::assertNotContains('Guides', $crawler
            ->filter('aside h2')
            ->each(static fn(Crawler $heading): string => $heading->text()));
    }

    public function test_example_page_shows_the_description_and_the_related_docs_next_to_the_code(): void
    {
        $client = self::createClient();
        $crawler = $client->request('GET', '/reading/dbal/limit_offset/');

        self::assertResponseIsSuccessful();
        static::assertSame(
            ['About', 'Related docs'],
            $crawler->filter('aside h2')->each(static fn(Crawler $heading): string => $heading->text()),
        );
        static::assertCount(1, $crawler->filter('aside #example-description'));
        static::assertCount(1, $crawler->filter('aside a[href="/documentation/components/adapters/doctrine/"]'));
        static::assertSame('code.php', $crawler->filter('#code [data-code-file]')->text());
    }

    public function test_try_it_in_playground_link_exists_on_example_page(): void
    {
        $client = self::createClient();
        $crawler = $client->request('GET', '/caching/cache/');

        self::assertResponseIsSuccessful();
        $link = $crawler->filter('aside a:contains("Run in Playground")');
        static::assertCount(1, $link);
        static::assertStringContainsString('/playground/', type_string()->assert($link->attr('href')));
    }

    public function test_unknown_example_is_not_found(): void
    {
        $client = self::createClient();
        $client->request('GET', '/join/join/');

        self::assertResponseStatusCodeSame(404);
    }

    public function test_unknown_example_playground_is_not_found(): void
    {
        $client = self::createClient();
        $client->request('GET', '/playground/join/join/');

        self::assertResponseStatusCodeSame(404);
    }

    public function test_unknown_option_is_not_found(): void
    {
        $client = self::createClient();
        $client->request('GET', '/reading/dbal/none/');

        self::assertResponseStatusCodeSame(404);
    }

    public function test_unknown_topic_is_not_found(): void
    {
        $client = self::createClient();
        $client->request('GET', '/data_reading/');

        self::assertResponseStatusCodeSame(404);
    }

    #[Override]
    protected static function getKernelClass(): string
    {
        return Kernel::class;
    }
}
