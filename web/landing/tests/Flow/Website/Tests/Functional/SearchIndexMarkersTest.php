<?php

declare(strict_types=1);

namespace Flow\Website\Tests\Functional;

use Flow\Website\Blog\Posts;
use Flow\Website\Kernel;
use Override;
use PHPUnit\Framework\Attributes\TestWith;
use Symfony\Bundle\FrameworkBundle\Test\WebTestCase;

use function sprintf;

final class SearchIndexMarkersTest extends WebTestCase
{
    #[TestWith(['/documentation/quick-start/', 'Docs'])]
    #[TestWith(['/documentation/dsl/core/get-as-array/', 'DSL'])]
    #[TestWith(['/guides/read-large-csv-file-in-php/', 'Guides'])]
    #[TestWith(['/caching/cache/', 'Examples'])]
    public function test_indexed_page_has_one_body_one_kind_and_a_title(string $path, string $kind): void
    {
        $crawler = self::createClient()->request('GET', $path);

        self::assertResponseIsSuccessful();
        static::assertCount(1, $crawler->filter('[data-pagefind-body]'));
        static::assertCount(1, $crawler->filter('[data-pagefind-filter^="kind:"]'));
        static::assertCount(1, $crawler->filter(sprintf('[data-pagefind-filter="kind:%s"]', $kind)));
        static::assertGreaterThanOrEqual(
            1,
            $crawler->filter('[data-pagefind-meta^="title:"], [data-pagefind-body] h1')->count(),
        );
        static::assertCount(0, $crawler->filter('[data-pagefind-filter^="type:"]'));
    }

    public function test_documentation_page_title_comes_from_its_heading(): void
    {
        $crawler = self::createClient()->request('GET', '/documentation/quick-start/');

        self::assertResponseIsSuccessful();
        static::assertCount(0, $crawler->filter('[data-pagefind-meta^="title:"]'));
        static::assertCount(1, $crawler->filter('[data-pagefind-body] h1'));
    }

    public function test_blog_post_has_one_body_one_kind_and_one_title(): void
    {
        $post = new Posts()->all()[0];

        $crawler = self::createClient()
            ->request('GET', sprintf('/blog/%s/%s/', $post->date->format('Y-m-d'), $post->slug));

        self::assertResponseIsSuccessful();
        static::assertCount(1, $crawler->filter('[data-pagefind-body]'));
        static::assertCount(1, $crawler->filter('[data-pagefind-filter^="kind:"]'));
        static::assertCount(1, $crawler->filter('[data-pagefind-filter="kind:Blog"]'));
        static::assertCount(1, $crawler->filter(sprintf('[data-pagefind-meta="title:%s"]', $post->title)));
        static::assertCount(0, $crawler->filter('[data-pagefind-filter^="type:"]'));
    }

    #[TestWith(['/reading/dbal/limit_offset/'])]
    #[TestWith(['/documentation/installation/packages/telemetry/'])]
    #[TestWith(['/examples/'])]
    #[TestWith(['/guides/'])]
    #[TestWith(['/blog/'])]
    #[TestWith(['/'])]
    public function test_page_outside_the_index_has_no_body(string $path): void
    {
        $crawler = self::createClient()->request('GET', $path);

        self::assertResponseIsSuccessful();
        static::assertCount(0, $crawler->filter('[data-pagefind-body]'));
    }

    public function test_dsl_module_function_list_is_ignored(): void
    {
        $crawler = self::createClient()->request('GET', '/documentation/dsl/parquet/');

        self::assertResponseIsSuccessful();
        static::assertGreaterThan(0, $crawler->filter('[data-dsl-function]')->count());
        static::assertSame(
            $crawler->filter('[data-dsl-function]')->count(),
            $crawler->filter('[data-pagefind-body] [data-pagefind-ignore] [data-dsl-function]')->count(),
        );
        static::assertCount(
            0,
            $crawler->filter('[data-pagefind-body] > h1[data-pagefind-ignore], [data-pagefind-ignore] h1'),
        );
    }

    public function test_documentation_page_chrome_is_ignored(): void
    {
        $crawler = self::createClient()->request('GET', '/documentation/components/libs/telemetry/');

        self::assertResponseIsSuccessful();
        static::assertCount(
            1,
            $crawler->filter('[data-pagefind-body] [data-pagefind-ignore] button[popovertarget="docs-mobile-nav"]'),
        );
        static::assertCount(1, $crawler->filter('[data-pagefind-body] .toc-wrapper[data-pagefind-ignore]'));
    }

    public function test_heading_text_carries_no_permalink_symbol(): void
    {
        $crawler = self::createClient()->request('GET', '/documentation/components/libs/telemetry/');

        self::assertResponseIsSuccessful();
        static::assertSame('Telemetry', $crawler->filter('[data-pagefind-body] h1')->text());
        static::assertSame('', $crawler->filter('[data-pagefind-body] h1 a.heading-permalink')->text());
    }

    public function test_package_navigation_is_ignored(): void
    {
        $crawler = self::createClient()->request('GET', '/documentation/components/libs/telemetry/');

        self::assertResponseIsSuccessful();
        static::assertCount(1, $crawler->filter('[data-pagefind-body] nav.package-nav[data-pagefind-ignore]'));
    }

    public function test_code_sample_header_and_gutter_are_ignored(): void
    {
        $crawler = self::createClient()->request('GET', '/documentation/dsl/core/get-as-array/');

        self::assertResponseIsSuccessful();
        $samples = $crawler->filter('[data-pagefind-body] .code-sample-box')->count();
        static::assertGreaterThan(0, $samples);
        static::assertCount(
            $samples,
            $crawler->filter('[data-pagefind-body] .code-sample-header[data-pagefind-ignore]'),
        );
        static::assertCount(
            $samples,
            $crawler->filter('[data-pagefind-body] .code-sample-numbers[data-pagefind-ignore]'),
        );
        static::assertCount(0, $crawler->filter('[data-pagefind-body] .code-sample-code[data-pagefind-ignore]'));
    }

    public function test_documentation_back_link_is_ignored(): void
    {
        $crawler = self::createClient()->request('GET', '/documentation/installation/docker/');

        self::assertResponseIsSuccessful();
        static::assertCount(1, $crawler->filter('[data-pagefind-body] a.back-link[data-pagefind-ignore]'));
    }

    public function test_code_tabs_labels_are_ignored(): void
    {
        $crawler = self::createClient()->request('GET', '/guides/opentelemetry-collector-for-php/');

        self::assertResponseIsSuccessful();
        static::assertGreaterThan(
            0,
            $crawler->filter('[data-pagefind-body] .code-tabs-list[data-pagefind-ignore]')->count(),
        );
        static::assertSame(
            $crawler->filter('[data-pagefind-body] .code-tabs-label')->count(),
            $crawler->filter('[data-pagefind-body] .code-tabs-label[data-pagefind-ignore]')->count(),
        );
    }

    #[Override]
    protected static function getKernelClass(): string
    {
        return Kernel::class;
    }
}
