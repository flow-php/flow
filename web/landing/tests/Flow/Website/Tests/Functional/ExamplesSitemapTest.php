<?php

declare(strict_types=1);

namespace Flow\Website\Tests\Functional;

use Flow\Website\Kernel;
use Override;
use Symfony\Bundle\FrameworkBundle\Test\WebTestCase;

use function Flow\Types\DSL\type_string;
use function substr_count;

final class ExamplesSitemapTest extends WebTestCase
{
    public function test_default_sitemap_lists_the_examples_hub(): void
    {
        $client = self::createClient();
        $client->request('GET', '/sitemap.default.xml');

        self::assertResponseIsSuccessful();
        static::assertStringContainsString(
            '/examples/</loc>',
            type_string()->assert($client->getResponse()->getContent()),
        );
    }

    public function test_examples_sitemap_lists_every_built_page_and_no_root(): void
    {
        $client = self::createClient();
        $client->request('GET', '/sitemap.examples.xml');

        self::assertResponseIsSuccessful();
        $sitemap = type_string()->assert($client->getResponse()->getContent());
        static::assertSame(120, substr_count($sitemap, '<loc>'));
        static::assertStringContainsString('/transformations/array/expand/</loc>', $sitemap);
        static::assertStringNotContainsString('/transformations/array/</loc>', $sitemap);
        static::assertStringNotContainsString('/reading/</loc>', $sitemap);
    }

    #[Override]
    protected static function getKernelClass(): string
    {
        return Kernel::class;
    }
}
