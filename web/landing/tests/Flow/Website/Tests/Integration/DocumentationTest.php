<?php

declare(strict_types=1);

namespace Flow\Website\Tests\Integration;

use Flow\Website\Kernel;
use Override;
use Symfony\Bundle\FrameworkBundle\Test\WebTestCase;
use Symfony\Component\DomCrawler\Crawler;

use function Flow\Types\DSL\type_string;
use function preg_replace;
use function trim;

final class DocumentationTest extends WebTestCase
{
    public function test_documentation_dsl_function_page(): void
    {
        $client = self::createClient();

        $client->request('GET', '/documentation/dsl/core/df/');

        self::assertResponseIsSuccessful();
        self::assertSelectorExists('[data-dsl-function]');
        self::assertSelectorExists('[data-dsl-source-link]');
        static::assertStringContainsString(
            'https://github.com',
            type_string()->assert($client->getCrawler()->filter('[data-dsl-source-link]')->attr('href')),
        );
        self::assertSelectorExists('pre');
        self::assertSelectorExists('[data-code-viewer-language-value="php"]');
    }

    public function test_pipe_step_with_a_flow_method_links_the_method(): void
    {
        $crawler = self::createClient()->request('GET', '/documentation/dsl/core/read/');

        self::assertResponseIsSuccessful();
        static::assertSame(
            'Pipe operator step. Use it with |> to build a pipeline, or call Flow::read().',
            trim(type_string()->assert(preg_replace('/\s+/', ' ', $crawler->filter('[data-dsl-pipe-hint]')->text()))),
        );
        static::assertSame(
            [
                '/documentation/components/core/pipe-operator/',
                '/documentation/api/core/classes/Flow-ETL-Flow.html#method_read',
            ],
            $crawler->filter('[data-dsl-pipe-hint] a')->each(static fn(Crawler $link): ?string => $link->attr('href')),
        );
        static::assertCount(
            1,
            $crawler->filter('[data-pagefind-body] [data-dsl-pipe-hint]:not([data-pagefind-ignore])'),
        );
    }

    public function test_pipe_step_with_a_data_frame_method_links_the_method(): void
    {
        $crawler = self::createClient()->request('GET', '/documentation/dsl/core/filter/');

        self::assertResponseIsSuccessful();
        static::assertSame(
            'Pipe operator step. Use it with |> to build a pipeline, or call DataFrame::filter().',
            trim(type_string()->assert(preg_replace('/\s+/', ' ', $crawler->filter('[data-dsl-pipe-hint]')->text()))),
        );
        static::assertSame(
            '/documentation/api/core/classes/Flow-ETL-API-DataFrame.html#method_filter',
            $crawler->filter('[data-dsl-pipe-hint] a')->eq(1)->attr('href'),
        );
    }

    public function test_pipe_step_without_a_method_names_no_method(): void
    {
        $crawler = self::createClient()->request('GET', '/documentation/dsl/core/pivot/');

        self::assertResponseIsSuccessful();
        static::assertSame(
            'Pipe operator step. Use it with |> to build a pipeline.',
            trim($crawler->filter('[data-dsl-pipe-hint]')->text()),
        );
        static::assertCount(1, $crawler->filter('[data-dsl-pipe-hint] a'));
    }

    public function test_function_that_is_not_a_pipe_step_has_no_hint(): void
    {
        $crawler = self::createClient()->request('GET', '/documentation/dsl/core/df/');

        self::assertResponseIsSuccessful();
        static::assertCount(0, $crawler->filter('[data-dsl-pipe-hint]'));
    }

    public function test_documentation_dsl_page(): void
    {
        $client = self::createClient();

        $client->request('GET', '/documentation/dsl/');

        self::assertResponseIsSuccessful();
        static::assertGreaterThan(0, $client->getCrawler()->filter('[data-dsl-function]')->count());
        static::assertGreaterThan(0, $client->getCrawler()->filter('[data-dsl-source-link]')->count());
        static::assertGreaterThan(0, $client->getCrawler()->filter('[data-dsl-module]')->count());
        static::assertGreaterThan(0, $client->getCrawler()->filter('[data-dsl-type]')->count());
    }

    #[Override]
    protected static function getKernelClass(): string
    {
        return Kernel::class;
    }
}
