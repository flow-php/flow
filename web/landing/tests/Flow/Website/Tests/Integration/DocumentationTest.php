<?php

declare(strict_types=1);

namespace Flow\Website\Tests\Integration;

use Flow\Website\Kernel;
use Override;
use Symfony\Bundle\FrameworkBundle\Test\WebTestCase;

use function Flow\Types\DSL\type_string;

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
