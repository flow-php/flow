<?php

declare(strict_types=1);

namespace Flow\Website\Tests\Integration;

use Flow\Website\Kernel;
use Flow\Website\Service\Documentation\ApiReference;
use Flow\Website\StaticSourceProvider\ApiReferenceProvider;
use NorbertTech\StaticContentGeneratorBundle\Content\Source;
use Override;
use PHPUnit\Framework\Attributes\TestWith;
use Symfony\Bundle\FrameworkBundle\Test\WebTestCase;
use Symfony\Component\DomCrawler\Crawler;

use function array_filter;
use function array_values;
use function count;
use function Flow\Types\DSL\type_instance_of;
use function Flow\Types\DSL\type_list;
use function Flow\Types\DSL\type_map;
use function Flow\Types\DSL\type_string;
use function json_decode;
use function preg_replace;
use function sort;
use function str_contains;
use function strlen;
use function trim;

final class DocumentationTest extends WebTestCase
{
    public function test_class_page_keeps_its_url(): void
    {
        $crawler = self::createClient()->request('GET', '/documentation/api/type/flow.etl.api.dataframe/');

        self::assertResponseIsSuccessful();
        static::assertSame(
            'Flow\ETL\API\DataFrame',
            $crawler->filter('[data-api-breadcrumb-copy]')->attr('data-clipboard-text'),
        );
        static::assertCount(1, $crawler->filter('#method_filter'));
    }

    public function test_package_index_renders(): void
    {
        $crawler = self::createClient()
            ->request('GET', '/documentation/api/package/flow-php/symfony-telemetry-bundle/');

        self::assertResponseIsSuccessful();
        static::assertSame(
            'flow-php/symfony-telemetry-bundle',
            trim($crawler->filter('[data-api-package-name]')->text()),
        );
    }

    public function test_unknown_api_path_returns_404(): void
    {
        $client = self::createClient();
        $client->followRedirects();

        foreach ([
            '/documentation/api/type/flow.etl.missing/',
            '/documentation/api/namespace/flow.missing/',
            '/documentation/api/core/indices/files.html',
            '/documentation/api/missing/index.html',
        ] as $url) {
            $client->request('GET', $url);
            self::assertResponseStatusCodeSame(404, $url);
        }
    }

    public function test_class_page_has_method_anchors(): void
    {
        $crawler = self::createClient()->request('GET', '/documentation/api/type/flow.etl.api.dataframe/');

        self::assertResponseIsSuccessful();
        static::assertSame(
            '#method_filter',
            $crawler
                ->filter('[data-api-member-index] a')
                ->reduce(static fn(Crawler $link): bool => $link->text() === 'filter()')
                ->attr('href'),
        );
        static::assertStringStartsWith(
            'public function filter(',
            trim($crawler->filter('#method_filter .code-sample-code')->text()),
        );
    }

    public function test_class_page_links_creating_dsl_function(): void
    {
        $crawler = self::createClient()->request('GET', '/documentation/api/type/flow.etl.flow/');

        self::assertResponseIsSuccessful();
        static::assertContains(
            '/documentation/api/namespace/flow.etl.dsl/#function_df',
            $crawler->filter('[data-api-dsl-creators] a')->extract(['href']),
        );
    }

    public function test_loader_page_lists_implementers(): void
    {
        $crawler = self::createClient()->request('GET', '/documentation/api/type/flow.etl.io.loader/');

        self::assertResponseIsSuccessful();
        static::assertCount(10, $crawler->filter('ul[data-api-implemented-by] li'));
        $more = $crawler->filter('details[data-api-implemented-by-more]');
        static::assertGreaterThanOrEqual(6, $more->filter('li')->count());
        static::assertSame('Show ' . $more->filter('li')->count() . ' more', trim($more->filter('summary')->text()));
        $first = $crawler->filter('ul[data-api-implemented-by] li')->first();
        static::assertMatchesRegularExpression('/^[CE]$/', trim($first->filter('.api-tree-kind')->text()));
        static::assertStringNotContainsString('\\', $first->filter('a')->text());
        static::assertStringStartsWith('Flow\\', trim($first->filter('a + span')->text()));
    }

    public function test_exception_page_shows_thrown_by(): void
    {
        $crawler = self::createClient()
            ->request('GET', '/documentation/api/type/flow.etl.foundation.exception.invalidargumentexception/');

        self::assertResponseIsSuccessful();
        static::assertGreaterThan(0, $crawler->filter('[data-api-thrown-by] li a')->count());
        static::assertStringContainsString(
            '#method_',
            (string) $crawler->filter('[data-api-thrown-by] li a')->first()->attr('href'),
        );
        static::assertMatchesRegularExpression(
            '/^[A-Za-z0-9_]+::[A-Za-z0-9_]+\\(\\)$/',
            trim($crawler->filter('[data-api-thrown-by] li a')->first()->text()),
        );
    }

    public function test_empty_type_shows_inherits_line(): void
    {
        $crawler = self::createClient()->request('GET', '/documentation/api/type/flow.telemetry.filter.notcompilable/');

        self::assertResponseIsSuccessful();
        static::assertSame(
            'No public members of its own. Inherits from RuntimeException.',
            trim((string) preg_replace('/\s+/', ' ', $crawler->filter('[data-api-no-members]')->text())),
        );
    }

    public function test_class_page_links_package_documentation(): void
    {
        $crawler = self::createClient()->request('GET', '/documentation/api/type/flow.etl.api.dataframe/');

        static::assertSame(
            '/documentation/components/core/core',
            $crawler->filter('[data-api-package-documentation]')->attr('href'),
        );
    }

    public function test_enum_page_lists_cases(): void
    {
        $crawler = self::createClient()->request('GET', '/documentation/api/type/flow.etl.io.filesystem.savemode/');

        self::assertResponseIsSuccessful();
        static::assertSame('enum', trim($crawler->filter('[data-api-kind]')->text()));
        static::assertSame(
            ['Append', "'append'"],
            $crawler->filter('#case_append td')->each(static fn(Crawler $td): string => trim($td->text())),
        );
    }

    public function test_class_page_has_no_pagefind_body(): void
    {
        self::createClient()->request('GET', '/documentation/api/type/flow.etl.api.dataframe/');

        self::assertResponseIsSuccessful();
        self::assertSelectorNotExists('[data-pagefind-body]');
    }

    public function test_inherited_methods_link_to_declaring_type(): void
    {
        $crawler = self::createClient()
            ->request('GET', '/documentation/api/type/flow.etl.storage.residentrowsstorage/');

        self::assertResponseIsSuccessful();
        static::assertContains(
            '/documentation/api/type/flow.etl.storage.rowsstorage/#method_append',
            $crawler->filter('[data-api-inherited-methods] a')->extract(['href']),
        );
    }

    public function test_namespace_page_lists_its_direct_types_only(): void
    {
        $crawler = self::createClient()->request('GET', '/documentation/api/namespace/flow.etl.api/');

        self::assertResponseIsSuccessful();
        static::assertSame('Flow\ETL\API', trim($crawler->filter('[data-api-namespace-title]')->text()));
        $links = $crawler->filter('[data-api-namespace-types] a')->extract(['href']);
        static::assertContains('/documentation/api/type/flow.etl.api.dataframe/', $links);
        static::assertSame(
            [],
            array_values(array_filter($links, static fn(string $href): bool => str_contains(
                $href,
                'Flow-ETL-API-Transformation-',
            ))),
        );
    }

    public function test_namespace_page_navigation_shows_tabs_parent_title_and_child_namespaces(): void
    {
        $crawler = self::createClient()->request('GET', '/documentation/api/namespace/flow.etl.api/');

        self::assertResponseIsSuccessful();
        $nav = $crawler->filter('aside [data-api-tree]');
        static::assertCount(0, $crawler->filter('[data-api-nav-back]'));
        static::assertSame('flow-php/etl', $nav->filter('[data-api-nav-package]')->text());
        static::assertMatchesRegularExpression('/^API \d+$/', trim($nav->filter('[data-api-nav-tab="types"]')->text()));
        static::assertMatchesRegularExpression(
            '/^DSL \d+$/',
            trim($nav->filter('[data-api-nav-tab="functions"]')->text()),
        );
        static::assertSame('true', $nav->filter('[data-api-nav-tab="types"]')->attr('aria-current'));
        static::assertSame(['ETL', '/documentation/api/namespace/flow.etl/'], [
            trim($nav->filter('[data-api-nav-parent]')->text()),
            $nav->filter('[data-api-nav-parent]')->attr('href'),
        ]);
        static::assertSame(['API', 'Flow\ETL\API'], [
            trim($nav->filter('[data-api-nav-heading]')->text()),
            $nav->filter('[data-api-nav-heading]')->attr('title'),
        ]);
        static::assertSame('p', $nav->filter('[data-api-nav-heading]')->nodeName());
        static::assertSame(
            'Types ' . $nav->filter('[data-api-nav-types] li')->count(),
            trim($nav->filter('[data-api-nav-types-label]')->text()),
        );
        static::assertContains(
            '/documentation/api/namespace/flow.etl.api.transformation/',
            $nav->filter('[data-api-nav-children] a')->extract(['href']),
        );
        static::assertCount(0, $nav->filter('details'));
        static::assertCount(1, $nav->filter('[data-api-nav-types] ~ [data-api-nav-children]'));
        static::assertCount(0, $nav->filter('[data-api-nav-children] ~ [data-api-nav-types]'));
    }

    public function test_documentation_sitemap_lists_the_reference_pages(): void
    {
        $client = self::createClient();
        $client->request('GET', '/sitemap.documentation.xml');

        self::assertResponseIsSuccessful();

        foreach ([
            '/documentation/api/</loc>',
            '/documentation/api/package/flow-php/etl/</loc>',
            '/documentation/api/namespace/flow.etl.dsl/</loc>',
            '/documentation/api/type/flow.etl.api.dataframe/</loc>',
        ] as $address) {
            static::assertStringContainsString($address, (string) $client->getResponse()->getContent());
        }
    }

    #[TestWith(['flow.floe.dsl'])]
    #[TestWith(['flow.etl.adapter.http'])]
    public function test_function_namespace_without_a_parent_page_has_no_parent_row(string $slug): void
    {
        $crawler = self::createClient()->request('GET', '/documentation/api/namespace/' . $slug . '/');

        self::assertResponseIsSuccessful();
        static::assertCount(0, $crawler->filter('aside [data-api-nav-parent]'));
    }

    public function test_class_page_navigation_marks_current_type_and_links_its_namespace(): void
    {
        $crawler = self::createClient()->request('GET', '/documentation/api/type/flow.etl.io.filesystem.savemode/');

        self::assertResponseIsSuccessful();
        $nav = $crawler->filter('aside [data-api-tree]');
        static::assertSame(
            'SaveMode',
            trim($nav->filter('[data-api-nav-types] [aria-current="page"] .truncate')->text()),
        );
        static::assertSame(
            '/documentation/api/namespace/flow.etl.io.filesystem/',
            $nav->filter('[data-api-nav-heading]')->attr('href'),
        );
        static::assertSame('true', $nav->filter('[data-api-nav-tab="types"]')->attr('aria-current'));
        static::assertNull($nav->filter('[data-api-nav-tab="functions"]')->attr('aria-current'));
        static::assertSame(
            '/documentation/api/namespace/flow.etl.io.filesystem/',
            $crawler->filter('[data-api-breadcrumb] a')->last()->attr('href'),
        );
    }

    public function test_class_breadcrumb_links_package_root_and_levels_and_ends_on_the_type(): void
    {
        $crawler = self::createClient()->request('GET', '/documentation/api/type/flow.etl.api.dataframe/');

        self::assertResponseIsSuccessful();
        $breadcrumb = $crawler->filter('nav[aria-label="Breadcrumb"] ol');
        static::assertSame(
            [
                ['Reference',    '/documentation/api/'],
                ['flow-php/etl', '/documentation/api/package/flow-php/etl/'],
                ['ETL',          '/documentation/api/namespace/flow.etl/'],
                ['API',          '/documentation/api/namespace/flow.etl.api/'],
            ],
            $breadcrumb
                ->filter('a')
                ->each(static fn(Crawler $link): array => [$link->text(), (string) $link->attr('href')]),
        );
        static::assertSame(
            ['Reference', 'flow-php/etl', 'Flow', 'ETL', 'API', 'DataFrame'],
            $breadcrumb->filter('li:not(.api-breadcrumb-copy)')->each(static fn(Crawler $crumb): string => trim(
                $crumb->text(),
            )),
        );
        static::assertSame('DataFrame', $breadcrumb->filter('[aria-current="page"]')->text());
        static::assertSame(
            'Flow\ETL\API\DataFrame',
            $breadcrumb->filter('[data-api-breadcrumb-copy]')->attr('data-clipboard-text'),
        );
        static::assertCount(0, $crawler->filter('.eyebrow, [data-api-type-name]'));
    }

    public function test_hub_lists_every_package_with_api_under_its_kind(): void
    {
        $crawler = self::createClient()->request('GET', '/documentation/api/');

        self::assertResponseIsSuccessful();
        static::assertSame('API reference', trim($crawler->filter('h1')->text()));
        $parquet = $crawler
            ->filter('#libraries [data-api-hub-package]')
            ->reduce(
                static fn(Crawler $card): bool => (
                    str_contains($card->text(), 'parquet-viewer') === false
                    && str_contains($card->text(), 'flow-php/parquet')
                ),
            );
        static::assertSame('/documentation/api/package/flow-php/parquet/', $parquet->filter('h3 a')->attr('href'));
        static::assertMatchesRegularExpression(
            '/^\d+ types?$/',
            trim($parquet->filter('[data-api-hub-types]')->text()),
        );
        static::assertMatchesRegularExpression(
            '/^\d+ functions?$/',
            trim($parquet->filter('[data-api-hub-functions]')->text()),
        );
        static::assertNotContains('flow-php/dremel', $crawler
            ->filter('[data-api-hub-package] h3')
            ->each(static fn(Crawler $h): string => trim($h->text())));
        static::assertCount(0, $crawler->filter('#extension'));
        static::assertCount(0, $crawler->filter('[data-api-breadcrumb]'));
        static::assertSame(
            ['Core', 'Adapters', 'Libraries', 'Bridges'],
            $crawler
                ->filter('[data-api-hub-filters] [data-tag-filter-actions] button')
                ->extract(['data-tag-filter-tag-param']),
        );
        static::assertContains(
            'Parquet',
            $crawler
                ->filter('[data-api-hub-filters] [data-tag-filter-bar] button')
                ->extract(['data-tag-filter-tag-param']),
        );
        static::assertSame(
            'all packages',
            trim($crawler->filter('[data-api-hub-filters] [data-tag-filter-selected]')->first()->text()),
        );
        static::assertSame('api_hub', $crawler->filter('[data-search-trigger="api_hub"]')->attr('data-search-trigger'));
    }

    public function test_hub_featured_card_links_only_to_pages_that_resolve(): void
    {
        $client = self::createClient();
        $links = type_list(type_string())
            ->assert(
                $client->request('GET', '/documentation/api/')->filter('[data-api-hub-featured] a')->extract(['href']),
            );

        static::assertContains('/documentation/api/namespace/flow.etl.dsl/', $links);
        static::assertContains('/documentation/api/type/flow.etl.api.dataframe/', $links);

        foreach ($links as $link) {
            $client->request('GET', $link);
            self::assertResponseIsSuccessful($link);
        }
    }

    public function test_package_page_shows_a_functions_tile_per_function_namespace_and_a_types_tile(): void
    {
        $crawler = self::createClient()->request('GET', '/documentation/api/package/flow-php/etl/');

        self::assertResponseIsSuccessful();
        $tiles = $crawler->filter('[data-api-functions-tile]');
        static::assertSame(
            [
                '/documentation/api/namespace/flow.etl.dsl/',
                '/documentation/api/namespace/flow.floe.dsl/',
                '/documentation/api/namespace/flow.serializer.dsl/',
            ],
            $tiles->extract(['href']),
        );
        static::assertMatchesRegularExpression('/^\d+ DSL \x{B7} Flow\\\\ETL\\\\DSL$/u', trim($tiles->first()->text()));
        static::assertSame('#types', $crawler->filter('[data-api-types-tile]')->attr('href'));
        static::assertCount(1, $crawler->filter('table#types'));
    }

    public function test_package_without_functions_shows_no_functions_tile_or_row(): void
    {
        $crawler = self::createClient()->request('GET', '/documentation/api/package/flow-php/snappy/');

        self::assertResponseIsSuccessful();
        static::assertCount(0, $crawler->filter('[data-api-functions-tile]'));
        static::assertCount(0, $crawler->filter('[data-api-nav-tabs]'));
        static::assertSame('flow-php/snappy', $crawler->filter('aside [data-api-nav-package]')->text());
        static::assertCount(1, $crawler->filter('[data-api-types-tile]'));
    }

    public function test_reference_pages_label_the_mobile_navigation_as_reference(): void
    {
        $client = self::createClient();

        foreach ([
            '/documentation/api/namespace/flow.etl.dsl/',
            '/documentation/api/type/flow.etl.api.dataframe/',
        ] as $url) {
            $crawler = $client->request('GET', $url);
            static::assertSame(
                'Browse reference',
                trim($crawler->filter('button[popovertarget="docs-mobile-nav"][popovertargetaction="show"]')->text()),
            );
            static::assertSame('Reference', trim($crawler->filter('#docs-mobile-nav .sticky span')->text()));
        }

        $crawler = $client->request('GET', '/documentation/');
        static::assertSame(
            'Browse documentation',
            trim($crawler->filter('button[popovertarget="docs-mobile-nav"][popovertargetaction="show"]')->text()),
        );
        static::assertSame('Documentation', trim($crawler->filter('#docs-mobile-nav .sticky span')->text()));
    }

    public function test_docs_navigation_has_one_reference_row(): void
    {
        $crawler = self::createClient()->request('GET', '/documentation/');

        self::assertResponseIsSuccessful();
        $labels = $crawler->filter('nav[aria-label="Documentation"] a')->each(static fn(Crawler $link): string => trim(
            $link->text(),
        ));
        static::assertContains('Reference', $labels);
        static::assertNotContains('DSL References', $labels);
        static::assertNotContains('API reference', $labels);
        static::assertSame(
            '/documentation/api/',
            $crawler
                ->filter('nav[aria-label="Documentation"] a')
                ->reduce(static fn(Crawler $link): bool => trim($link->text()) === 'Reference')
                ->first()
                ->attr('href'),
        );
    }

    public function test_method_signature_carries_type_links(): void
    {
        $crawler = self::createClient()->request('GET', '/documentation/api/type/flow.etl.io.loader/');

        self::assertResponseIsSuccessful();
        $card = $crawler->filter('#method_load')->closest('[data-api-method]') ?? $crawler
            ->filter('[data-api-method]')
            ->first();
        $links = type_map(type_string(), type_string())->assert(json_decode(
            (string) $card->filter('[data-code-viewer-links-value]')->attr('data-code-viewer-links-value'),
            true,
        ));
        static::assertSame('/documentation/api/type/flow.etl.values.rows/', $links['Rows'] ?? null);
        static::assertArrayHasKey('Backend', $links);
        static::assertSame('View', trim($card->filter('[data-signature-source]')->text()));
        static::assertCount(1, $card->filter('[data-signature-source] img[src*="github"]'));
    }

    public function test_dsl_signature_links_its_return_type(): void
    {
        $crawler = self::createClient()->request('GET', '/documentation/api/namespace/flow.etl.adapter.csv/');

        self::assertResponseIsSuccessful();
        $links = type_map(type_string(), type_string())->assert(json_decode(
            (string) $crawler
                ->filter('#function_from_csv [data-code-viewer-links-value]')
                ->attr('data-code-viewer-links-value'),
            true,
        ));
        static::assertSame(
            '/documentation/api/type/flow.etl.adapter.csv.io.extractor.csvextractor/',
            $links['CSVExtractor'] ?? null,
        );
    }

    public function test_function_card_renders_its_docblock_above_the_signature(): void
    {
        $crawler = self::createClient()->request('GET', '/documentation/api/namespace/flow.etl.dsl/');

        self::assertResponseIsSuccessful();
        $card = $crawler->filter('#function_from_path_partitions');
        static::assertSame(
            '$path',
            trim($card->filter('[data-signature-intro] [data-api-params] .api-param-name')->first()->text()),
        );
        static::assertStringNotContainsString(
            '/**',
            (string) $card->filter('[data-clipboard-text]')->attr('data-clipboard-text'),
        );
        static::assertStringStartsWith(
            'from_path_partitions(',
            (string) $card->filter('[data-clipboard-text]')->attr('data-clipboard-text'),
        );
    }

    public function test_batch_by_docblock_links_its_types(): void
    {
        $crawler = self::createClient()->request('GET', '/documentation/api/type/flow.etl.api.dataframe/');

        self::assertResponseIsSuccessful();
        $card = $crawler->filter('#method_batchby');
        static::assertSame(
            '/documentation/api/type/flow.etl.foundation.exception.invalidargumentexception/',
            $card->filter('[data-api-throws] a.api-type-link')->attr('href'),
        );
        static::assertSame(
            '/documentation/api/type/flow.etl.functions.reference.reference/',
            $card->filter('[data-api-params] a.api-type-link')->attr('href'),
        );
    }

    public function test_ambiguous_short_name_stays_unresolved_unless_the_package_decides(): void
    {
        $reference = type_instance_of(ApiReference::class)->assert(self::getContainer()->get(ApiReference::class));

        static::assertNull($reference->resolveTypeName('Schema', [], 'Flow\\Filesystem', 'flow-php/filesystem'));
        static::assertSame('Flow\\ETL\\Values\\Schema', $reference->resolveTypeName(
            'Schema',
            [],
            'Flow\\ETL\\API',
            'flow-php/etl',
        ));
    }

    public function test_dsl_function_docblock_links_a_type(): void
    {
        $crawler = self::createClient()->request('GET', '/documentation/api/namespace/flow.etl.dsl/');

        self::assertResponseIsSuccessful();
        static::assertSame(
            '/documentation/api/type/flow.filesystem.path/',
            $crawler->filter('#function_from_path_partitions [data-api-params] a.api-type-link')->attr('href'),
        );
    }

    public function test_api_method_and_dsl_function_cards_share_one_header_without_copy_button(): void
    {
        $client = self::createClient();
        $structure = static fn(Crawler $card): array => $card->filter('.code-sample-header *')->each(
            static fn(Crawler $node): string => $node->nodeName() . '.' . (string) $node->attr('class'),
        );

        $api = $client->request('GET', '/documentation/api/type/flow.etl.api.dataframe/')->filter('#method_filter');
        $dsl = $client->request('GET', '/documentation/api/namespace/flow.etl.dsl/')->filter('#function_df');

        static::assertSame($structure($api), $structure($dsl));
        static::assertCount(0, $api->filter('.code-sample-copy'));
        static::assertCount(0, $dsl->filter('.code-sample-copy'));
        static::assertCount(0, $dsl->filter('.code-sample-language, .code-sample-lines'));
    }

    public function test_reference_id_routes_render_the_type_namespace_and_package_pages(): void
    {
        $client = self::createClient();

        $client->request('GET', '/documentation/api/type/flow.etl.api.dataframe/');
        self::assertResponseIsSuccessful();
        self::assertSelectorExists('#method_batchby');

        $client->request('GET', '/documentation/api/namespace/flow.etl.io.loader/');
        self::assertResponseIsSuccessful();

        $client->request('GET', '/documentation/api/package/flow-php/etl-adapter-csv/');
        self::assertResponseIsSuccessful();

        $client->request('GET', '/documentation/api/type/Flow.ETL.API.DataFrame/');
        self::assertResponseStatusCodeSame(404);

        $client->request('GET', '/documentation/api/package/flow-php/dremel/');
        self::assertResponseStatusCodeSame(404);
    }

    public function test_static_build_contains_the_reference_id_routes(): void
    {
        $sources = type_instance_of(ApiReferenceProvider::class)->assert(self::getContainer()->get(
            ApiReferenceProvider::class,
        ))->all();

        static::assertContainsEquals(
            new Source('documentation_api_type', ['slug' => 'flow.etl.api.dataframe']),
            $sources,
        );
        static::assertContainsEquals(
            new Source('documentation_api_namespace', ['slug' => 'flow.etl.io.loader']),
            $sources,
        );
        static::assertContainsEquals(
            new Source('documentation_api_package', ['vendor' => 'flow-php', 'name' => 'etl-adapter-csv']),
            $sources,
        );
    }

    public function test_function_namespace_page_lists_its_functions_under_group_headings(): void
    {
        $crawler = self::createClient()->request('GET', '/documentation/api/namespace/flow.etl.dsl/');

        self::assertResponseIsSuccessful();
        static::assertCount(241, $crawler->filter('[data-dsl-function]'));
        static::assertCount(1, $crawler->filter('#function_from_array'));
        static::assertCount(10, $crawler->filter('[data-function-group] > h3[id^="group_"]'));
        static::assertSame('Data Frame', trim($crawler->filter('#group_data-frame')->text()));
        static::assertCount(241, $crawler->filter('[data-dsl-function-list] li[data-group]'));
        static::assertCount(1, $crawler->filter('[data-dsl-function-list] [data-dsl-function-filter]'));
        static::assertSame('#function_df', $crawler->filter('[data-dsl-function-list] a[title="df"]')->attr('href'));
        static::assertSame(
            '?group=data-frame#group_data-frame',
            $crawler
                ->filter('aside [data-api-nav-function-groups] a')
                ->reduce(static fn(Crawler $link): bool => str_contains($link->text(), 'Data Frame'))
                ->attr('href'),
        );
        static::assertCount(0, $crawler->filter('[data-pagefind-body]'));
    }

    public function test_root_namespace_page_shows_the_adapter_functions_and_the_package_page_does_not(): void
    {
        $client = self::createClient();

        static::assertCount(
            3,
            $client
                ->request('GET', '/documentation/api/namespace/flow.etl.adapter.csv/')
                ->filter('[data-dsl-function]'),
        );
        static::assertCount(
            0,
            $client
                ->request('GET', '/documentation/api/package/flow-php/etl-adapter-csv/')
                ->filter('[data-dsl-function]'),
        );
    }

    public function test_static_build_contains_function_only_namespace_pages(): void
    {
        static::assertContainsEquals(
            new Source('documentation_api_namespace', ['slug' => 'flow.etl.dsl']),
            type_instance_of(ApiReferenceProvider::class)->assert(self::getContainer()->get(
                ApiReferenceProvider::class,
            ))->all(),
        );
    }

    public function test_function_namespace_page_marks_the_dsl_tab_lists_function_namespaces_and_breadcrumbs_each_segment(): void
    {
        $crawler = self::createClient()->request('GET', '/documentation/api/namespace/flow.etl.dsl/');

        self::assertResponseIsSuccessful();
        $nav = $crawler->filter('aside [data-api-tree]');
        static::assertSame('true', $nav->filter('[data-api-nav-tab="functions"]')->attr('aria-current'));
        static::assertSame(
            [
                '/documentation/api/namespace/flow.etl.dsl/',
                '/documentation/api/namespace/flow.floe.dsl/',
                '/documentation/api/namespace/flow.serializer.dsl/',
            ],
            $nav->filter('[data-api-nav-function-namespaces] a')->extract(['href']),
        );
        static::assertSame('page', $nav->filter('[data-api-nav-function-namespaces] a')->first()->attr('aria-current'));
        static::assertSame(
            ['Reference', 'flow-php/etl', 'Flow', 'ETL', 'DSL'],
            $crawler
                ->filter('[data-api-breadcrumb] ol > li:not(.api-breadcrumb-copy)')
                ->each(static fn(Crawler $crumb): string => trim($crumb->text())),
        );
        static::assertSame(
            [
                '/documentation/api/',
                '/documentation/api/package/flow-php/etl/',
                '/documentation/api/namespace/flow.etl/',
            ],
            $crawler->filter('[data-api-breadcrumb] ol a')->extract(['href']),
        );
    }

    public function test_no_page_links_to_the_removed_dsl_pages(): void
    {
        $client = self::createClient();

        foreach ([
            '/documentation/',
            '/documentation/api/',
            '/documentation/api/package/flow-php/etl/',
            '/documentation/api/namespace/flow.etl.dsl/',
            '/documentation/api/type/flow.etl.flow/',
        ] as $url) {
            static::assertStringNotContainsString(
                '/documentation/dsl/',
                type_string()->assert($client->request('GET', $url)->html()),
                $url,
            );
        }
    }

    public function test_namespace_breadcrumb_ends_on_its_own_segment(): void
    {
        $crawler = self::createClient()->request('GET', '/documentation/api/namespace/flow.etl.api.transformation/');

        self::assertResponseIsSuccessful();
        static::assertSame('Transformation', $crawler->filter('[data-api-breadcrumb] [aria-current="page"]')->text());
        static::assertSame(
            'Flow\ETL\API\Transformation',
            $crawler->filter('[data-api-breadcrumb-copy]')->attr('data-clipboard-text'),
        );
        static::assertCount(0, $crawler->filter('[data-api-nav-back]'));
    }

    public function test_method_card_renders_the_whole_docblock_above_the_signature(): void
    {
        $crawler = self::createClient()->request('GET', '/documentation/api/type/flow.etl.api.dataframe/');

        self::assertResponseIsSuccessful();
        static::assertGreaterThan(0, $crawler->filter('[data-signature-intro] [data-api-params]')->count());
        static::assertCount(0, $crawler->filter('[data-api-method] pre ~ *'));
        static::assertCount(
            0,
            $crawler->filter('[data-api-method] > [data-api-params], [data-api-method] > div > [data-api-params]'),
        );
    }

    public function test_namespace_type_table_links_the_source_file(): void
    {
        $crawler = self::createClient()->request('GET', '/documentation/api/namespace/flow.etl.api/');

        self::assertResponseIsSuccessful();
        static::assertContains(
            'https://github.com/flow-php/flow/blob/1.x/src/core/etl/src/Flow/ETL/API/DataFrame.php',
            $crawler->filter('[data-api-type-source]')->extract(['href']),
        );
        static::assertContains('Flow/ETL/API/DataFrame.php', $crawler
            ->filter('[data-api-type-source]')
            ->each(static fn(Crawler $link): string => $link->text()));
    }

    public function test_member_index_is_a_table_with_method_description_and_returns(): void
    {
        $crawler = self::createClient()->request('GET', '/documentation/api/type/flow.etl.api.dataframe/');

        self::assertResponseIsSuccessful();
        $index = $crawler->filter('table[data-api-member-index]');
        static::assertStringContainsString('lg:hidden', (string) $index->attr('class'));
        static::assertSame(
            ['Method', 'Description', 'Returns'],
            $index->filter('th')->each(static fn(Crawler $th): string => trim($th->text())),
        );
        static::assertContains('#method_aggregateby', $index->filter('tbody a')->extract(['href']));
        static::assertContains('self', $index
            ->filter('[data-api-member-returns]')
            ->each(static fn(Crawler $td): string => trim($td->text())));
    }

    public function test_aside_lists_every_method_as_a_link_to_its_card(): void
    {
        $crawler = self::createClient()->request('GET', '/documentation/api/type/flow.etl.api.dataframe/');

        self::assertResponseIsSuccessful();
        $cards = $crawler
            ->filter('[data-api-method]')
            ->each(static fn(Crawler $card): string => '#' . type_string()->assert($card->attr('id')));
        static::assertSame(
            $cards,
            $crawler->filter('aside [data-api-member-aside] a[href^="#method_"]')->extract(['href']),
        );
        static::assertSame(
            'Methods',
            $crawler->filter('aside [data-api-member-aside] .api-tree-label')->first()->text(),
        );
    }

    public function test_type_page_lists_constants_and_properties_above_methods(): void
    {
        $crawler = self::createClient()->request('GET', '/documentation/api/type/flow.etl.values.memory.memorybudget/');

        self::assertResponseIsSuccessful();
        static::assertSame(
            ['constants', 'properties', 'methods'],
            $crawler
                ->filter('article h2[id]')
                ->each(static fn(Crawler $heading): string => (string) $heading->attr('id')),
        );
        static::assertSame(
            ['Constants', 'Properties', 'Methods'],
            $crawler
                ->filter('aside [data-api-member-aside] .api-tree-label')
                ->each(static fn(Crawler $label): string => $label->text()),
        );
    }

    public function test_generic_arguments_show_on_the_supertype_and_not_as_a_tag(): void
    {
        $crawler = self::createClient()->request('GET', '/documentation/api/type/flow.types.type.native.stringtype/');

        self::assertResponseIsSuccessful();
        static::assertSame('Type<string>', $crawler->filter('[data-api-supertypes] .api-supertype')->text());
        static::assertCount(0, $crawler->filter('[data-api-tag="implements"]'));
        static::assertStringNotContainsString('@implements', $crawler->filter('article')->text());
    }

    public function test_alias_and_template_names_link_to_the_row_that_declares_them(): void
    {
        $client = self::createClient();
        $map = $client->request('GET', '/documentation/api/type/flow.types.type.logical.maptype/');

        self::assertResponseIsSuccessful();
        static::assertSame(
            ['#template_tkey', '#template_tvalue'],
            $map->filter('[data-api-supertype-arguments] a')->extract(['href']),
        );
        static::assertCount(1, $map->filter('[data-api-templates] #template_tkey'));

        $table = $client->request('GET', '/documentation/api/type/flow.postgresql.schema.table/');

        static::assertCount(1, $table->filter('[data-api-type-aliases] tr#alias_tableshape'));
        static::assertContains(
            '/documentation/api/type/flow.postgresql.schema.column/#alias_columnshape',
            $table->filter('[data-api-type-aliases] a')->extract(['href']),
        );
        static::assertContains('#alias_tableshape', $table->filter('[data-api-method] a')->extract(['href']));
    }

    public function test_type_aliases_and_templates_render_as_tables(): void
    {
        $client = self::createClient();
        $aliases = $client
            ->request('GET', '/documentation/api/type/flow.parquet.options/')
            ->filter('[data-api-type-aliases] tbody tr');

        self::assertResponseIsSuccessful();
        static::assertSame('ParquetOptions', $aliases->filter('td')->first()->text());
        static::assertSame('array<string, mixed>', $aliases->filter('td code')->text());
    }

    public function test_supertypes_outside_the_reference_say_where_they_come_from(): void
    {
        $client = self::createClient();

        static::assertSame(
            [
                ['Built into PHP', 'UnitEnum'],
                ['Built into PHP', 'BackedEnum'],
            ],
            $client
                ->request('GET', '/documentation/api/type/flow.etl.io.filesystem.savemode/')
                ->filter('[data-api-external-supertype]')
                ->extract(['data-type-note', 'data-type-fqn']),
        );

        $external = $client
            ->request(
                'GET',
                '/documentation/api/type/flow.bridge.symfony.telemetrybundle.profiler.flowtelemetrydatacollector/',
            )
            ->filter('[data-api-external-supertype]');

        static::assertSame(
            [['External package', 'Symfony\Component\HttpKernel\DataCollector\DataCollector']],
            $external->first()->extract(['data-type-note', 'data-type-fqn']),
        );
        static::assertCount(0, $external->filter('a'));
    }

    public function test_header_declares_the_type_and_lists_templates_and_creators(): void
    {
        $crawler = self::createClient()->request('GET', '/documentation/api/type/flow.types.type.logical.maptype/');

        self::assertResponseIsSuccessful();
        static::assertSame('final readonly class', $crawler->filter('[data-api-kind]')->text());
        static::assertSame(
            ['final readonly class MapType', 'implements Type<array<int|TKey, TValue>>'],
            $crawler->filter('[data-api-supertypes] > div')->each(static fn(Crawler $line): string => $line->text()),
        );
        static::assertSame(
            'TKey of array-key covariant, TValue covariant',
            $crawler->filter('[data-api-templates]')->text(),
        );
        static::assertSame('type_map()', $crawler->filter('[data-api-dsl-creators]')->text());
        static::assertCount(0, $crawler->filter('#templates'));
    }

    public function test_method_card_has_no_copy_button_and_aside_is_not_sticky(): void
    {
        $crawler = self::createClient()->request('GET', '/documentation/api/type/flow.etl.api.dataframe/');

        self::assertResponseIsSuccessful();
        static::assertCount(0, $crawler->filter('[data-api-method] .code-sample-copy'));
        static::assertCount(0, $crawler->filter('[data-api-method] .code-sample-lines'));
        static::assertNull($crawler->filter('aside [data-api-member-aside]')->closest('.api-tree-sticky'));
        static::assertNotContains(
            '#type-aliases',
            $crawler->filter('aside [data-api-member-aside] a')->extract(['href']),
        );
    }

    public function test_methods_heading_hides_on_desktop_only_when_no_section_precedes_it(): void
    {
        $client = self::createClient();

        static::assertStringContainsString(
            'lg:hidden',
            (string) $client
                ->request('GET', '/documentation/api/type/flow.types.type.native.stringtype/')
                ->filter('#methods')
                ->attr('class'),
        );
        static::assertStringNotContainsString(
            'lg:hidden',
            (string) $client
                ->request('GET', '/documentation/api/type/flow.parquet.options/')
                ->filter('#methods')
                ->attr('class'),
        );
    }

    public function test_returns_and_throws_share_the_parameter_grid(): void
    {
        $crawler = self::createClient()->request('GET', '/documentation/api/type/flow.etl.api.dataframe/');

        self::assertResponseIsSuccessful();
        static::assertGreaterThan(0, $crawler->filter('dl > .api-param[data-api-throws]')->count());
        static::assertSame(
            'Throws',
            trim($crawler->filter('dl > .api-param[data-api-throws] .api-param-name')->first()->text()),
        );
    }

    public function test_type_table_without_descriptions_has_no_description_column(): void
    {
        $crawler = self::createClient()->request('GET', '/documentation/api/namespace/flow.etl.api/');

        self::assertResponseIsSuccessful();
        static::assertSame(
            ['Type', 'Source src/core/etl/src/'],
            $crawler->filter('[data-api-namespace-types] th')->each(static fn(Crawler $th): string => trim(
                $th->text(),
            )),
        );
        static::assertCount(0, $crawler->filter('[data-api-type-summary]'));
    }

    public function test_package_page_content_has_no_namespace_rows(): void
    {
        $crawler = self::createClient()->request('GET', '/documentation/api/package/flow-php/etl/');

        self::assertResponseIsSuccessful();
        static::assertCount(0, $crawler->filter('article details'));
        static::assertCount(0, $crawler->filter('article a[href*="/namespaces/"]'));
        static::assertStringContainsString(
            'composer require flow-php/etl',
            $crawler->filter('[data-api-install]')->text(),
        );
        static::assertContains(
            '/documentation/api/type/flow.etl.flow/',
            $crawler->filter('[data-api-namespace-types] a')->extract(['href']),
        );
    }

    public function test_unknown_namespace_returns_404(): void
    {
        self::createClient()->request('GET', '/documentation/api/namespace/flow.etl.missing/');

        self::assertResponseStatusCodeSame(404);
    }

    public function test_class_page_nav_stays_under_30_kb(): void
    {
        $crawler = self::createClient()->request('GET', '/documentation/api/type/flow.etl.api.dataframe/');

        self::assertResponseIsSuccessful();
        static::assertLessThan(30_000, strlen($crawler->filter('aside nav')->first()->outerHtml()));
    }

    public function test_method_card_is_titled_with_its_name_and_links_its_source(): void
    {
        $crawler = self::createClient()->request('GET', '/documentation/api/type/flow.etl.api.dataframe/');

        self::assertResponseIsSuccessful();
        static::assertSame('filter', trim($crawler->filter('#method_filter .code-sample-title h3')->text()));
        static::assertSame('#method_filter', $crawler->filter('#method_filter .heading-permalink')->attr('href'));
        static::assertMatchesRegularExpression(
            '#^https://github.com/flow-php/flow/blob/1.x/src/core/etl/src/Flow/ETL/API/DataFrame.php\#L\d+$#',
            (string) $crawler->filter('#method_filter [data-signature-source]')->attr('href'),
        );
    }

    public function test_enum_page_aside_lists_only_present_sections(): void
    {
        $crawler = self::createClient()->request('GET', '/documentation/api/type/flow.etl.io.filesystem.savemode/');

        self::assertResponseIsSuccessful();
        static::assertSame(
            ['Cases', 'Methods'],
            $crawler
                ->filter('aside [data-api-member-aside] .api-tree-label')
                ->each(static fn(Crawler $label): string => $label->text()),
        );
        static::assertContains('#case_append', $crawler->filter('aside [data-api-member-aside] a')->extract(['href']));
        static::assertSame(
            ['UnitEnum', 'BackedEnum'],
            $crawler
                ->filter('[data-api-supertypes] .api-supertype')
                ->each(static fn(Crawler $chip): string => $chip->text()),
        );
    }

    public function test_docblock_keeps_preformatted_tables_and_lists(): void
    {
        $client = self::createClient();

        static::assertStringContainsString('| 1|       1|', implode("\n", $client
            ->request('GET', '/documentation/api/namespace/flow.etl.dsl/')
            ->filter('#function_array_expand pre[data-api-doc-pre]')
            ->each(static fn(Crawler $pre): string => $pre->text(null, false))));
        static::assertCount(
            3,
            $client
                ->request('GET', '/documentation/api/namespace/flow.etl.adapter.doctrine/')
                ->filter('#function_to_dbal_table_insert ul[data-api-doc-list] li'),
        );
    }

    public function test_implemented_interfaces_show_as_supertype_chips(): void
    {
        $crawler = self::createClient()
            ->request('GET', '/documentation/api/type/flow.etl.adapter.json.io.extractor.jsonextractor/');

        self::assertResponseIsSuccessful();
        static::assertSame(
            'implements',
            $crawler->filter('[data-api-supertypes] .api-supertype-label')->last()->text(),
        );
        static::assertCount(
            7,
            $crawler->filter('[data-api-supertypes] .api-supertype-label')->last()->nextAll()->filter('.api-supertype'),
        );
    }

    public function test_see_tag_naming_a_function_links_its_card(): void
    {
        $crawler = self::createClient()->request('GET', '/documentation/api/type/flow.postgresql.client.client/');

        self::assertResponseIsSuccessful();
        static::assertContains(
            '/documentation/api/namespace/flow.postgresql.dsl/#function_typed',
            $crawler->filter('#method_cursor a')->extract(['href']),
        );
        static::assertNull($crawler->filter('#method_cursor a[href$="#function_typed"]')->attr('data-type-fqn'));
    }

    public function test_see_tag_in_a_docblock_links_its_address(): void
    {
        $crawler = self::createClient()
            ->request('GET', '/documentation/api/type/flow.telemetry.filter.attributesource/');

        self::assertResponseIsSuccessful();
        static::assertContains(
            '/documentation/api/type/flow.telemetry.filter.attributefilter/#method_dropfunction',
            $crawler->filter('#method_select a')->extract(['href']),
        );
    }

    public function test_namespace_types_are_sorted_by_name(): void
    {
        $crawler = self::createClient()->request('GET', '/documentation/api/type/flow.etl.api.transformation.limit/');

        self::assertResponseIsSuccessful();
        $names = $crawler
            ->filter('aside [data-api-nav-types] .truncate')
            ->each(static fn(Crawler $name): string => $name->text());
        $sorted = $names;
        sort($sorted, SORT_STRING);
        static::assertSame($sorted, $names);
        static::assertGreaterThan(5, count($names));
    }

    public function test_method_card_shows_description_above_the_signature(): void
    {
        $crawler = self::createClient()->request('GET', '/documentation/api/type/flow.etl.api.dataframe/');

        self::assertResponseIsSuccessful();
        static::assertCount(
            1,
            $crawler->filter('#method_filter .code-sample-header + [data-signature-intro] + pre.code-sample'),
        );
    }

    public function test_constructor_card_comes_first(): void
    {
        $crawler = self::createClient()->request('GET', '/documentation/api/type/flow.etl.api.transformation.limit/');

        self::assertResponseIsSuccessful();
        static::assertSame('method___construct', $crawler->filter('[data-api-method]')->first()->attr('id'));
        static::assertSame('__construct()', trim($crawler->filter('[data-api-member-index] a')->first()->text()));
        self::assertSelectorNotExists('[data-api-no-members]');
    }

    #[Override]
    protected static function getKernelClass(): string
    {
        return Kernel::class;
    }
}
