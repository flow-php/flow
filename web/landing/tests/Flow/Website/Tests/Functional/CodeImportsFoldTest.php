<?php

declare(strict_types=1);

namespace Flow\Website\Tests\Functional;

use Flow\Website\Kernel;
use Flow\Website\Service\Examples;
use Override;
use Symfony\Bundle\FrameworkBundle\Test\WebTestCase;

use function Flow\Types\DSL\type_instance_of;

final class CodeImportsFoldTest extends WebTestCase
{
    public function test_blog_post_renders_code_viewer_with_folded_imports(): void
    {
        $client = self::createClient();
        $crawler = $client->request('GET', '/blog/2026-11-17/flow-php-release-0480/');

        self::assertResponseIsSuccessful();
        $box = $crawler->filter('article [data-controller="code-viewer"]')->first();

        static::assertSame('php', $box->attr('data-code-viewer-language-value'));
        static::assertSame(
            'blog',
            $box->filter('button[data-controller="clipboard"]')->attr('data-clipboard-kind-value'),
        );
        static::assertStringStartsWith(
            "<?php\n\nuse Flow\\ETL\\Runtime\\Heartbeat\\{Heartbeat, Pulse};",
            (string) $box->filter('button')->attr('data-clipboard-text'),
        );
        static::assertNull($box->filter('pre.code-sample details.code-imports')->attr('open'));
        static::assertSame("use \u{2026} 7 imports", $box->filter('details.code-imports > summary')->text());
        static::assertStringNotContainsString('syntax-highlight', (string) $client->getResponse()->getContent());
    }

    public function test_example_page_renders_code_viewer_with_full_source(): void
    {
        $client = self::createClient();
        $crawler = $client->request('GET', '/reading/array/');

        self::assertResponseIsSuccessful();
        $box = $crawler->filter('#code [data-controller="code-viewer"]');

        static::assertCount(1, $box);
        static::assertSame('php', $box->attr('data-code-viewer-language-value'));
        static::assertSame(
            type_instance_of(Examples::class)
                ->assert(self::getContainer()->get(Examples::class))
                ->code('reading', 'array'),
            $box->filter('button[data-controller="clipboard"]')->attr('data-clipboard-text'),
        );
        static::assertCount(1, $box->filter('pre#code-php.code-sample'));
        static::assertSame(
            'code.php',
            $box->filter('.code-sample-header .code-sample-title > [data-code-file]')->text(),
        );
        static::assertCount(1, $crawler->filter('#code .code-sample-header'));
        static::assertStringNotContainsString('syntax-highlight', (string) $client->getResponse()->getContent());
    }

    #[Override]
    protected static function getKernelClass(): string
    {
        return Kernel::class;
    }
}
