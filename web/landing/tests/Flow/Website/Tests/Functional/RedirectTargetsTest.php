<?php

declare(strict_types=1);

namespace Flow\Website\Tests\Functional;

use Flow\Website\Kernel;
use Flow\Website\Model\Documentation\DSLDefinition;
use Flow\Website\Service\Documentation\ApiReference;
use Flow\Website\Service\Documentation\DSLDefinitions;
use Flow\Website\Service\Examples;
use Override;
use Symfony\Bundle\FrameworkBundle\Test\WebTestCase;

use function array_count_values;
use function array_diff;
use function array_filter;
use function array_intersect;
use function array_keys;
use function array_map;
use function array_slice;
use function array_values;
use function dirname;
use function explode;
use function file;
use function Flow\Types\DSL\type_instance_of;
use function Flow\Types\DSL\type_string;
use function in_array;
use function parse_url;
use function preg_match_all;
use function rawurldecode;
use function str_contains;
use function str_starts_with;

final class RedirectTargetsTest extends WebTestCase
{
    private const string MAP = __DIR__ . '/../../../../../../../terraform/cloudflare/redirects.csv';

    public function test_every_fragment_is_a_topic_action(): void
    {
        $examples = new Examples(dirname(__DIR__, 5) . '/content/examples');
        $actions = array_map(static fn(string $topic): ?string => $examples->meta($topic)->action, $examples->topics());
        $targets = array_map(
            static fn(string $line): string => explode(',', $line, 2)[1],
            array_slice(file(self::MAP, FILE_IGNORE_NEW_LINES) ?: [], 1),
        );
        $fragments = array_map(static fn(string $target): string => rawurldecode(
            explode('#', $target, 2)[1],
        ), array_values(array_filter($targets, static fn(string $target): bool => str_contains($target, '#') && !str_starts_with($target, '/documentation/api/'))));

        static::assertNotSame([], $fragments);
        static::assertSame(
            [],
            array_values(array_filter(
                $fragments,
                static fn(string $fragment): bool => !in_array($fragment, $actions, true),
            )),
        );
    }

    public function test_every_api_reference_fragment_is_a_function_address(): void
    {
        $apiReference = type_instance_of(ApiReference::class)->assert(self::getContainer()->get(ApiReference::class));
        $functions = array_map(
            static fn(DSLDefinition $definition): ?string => $apiReference->address(type_string()->assert(
                $definition->data()['id'],
            )),
            type_instance_of(DSLDefinitions::class)->assert(self::getContainer()->get(DSLDefinitions::class))->all(),
        );
        $targets = array_values(array_filter(
            array_map(
                static fn(string $line): string => explode(',', $line, 2)[1],
                array_slice(file(self::MAP, FILE_IGNORE_NEW_LINES) ?: [], 1),
            ),
            static fn(string $target): bool => (
                str_contains($target, '#') && str_starts_with($target, '/documentation/api/')
            ),
        ));

        static::assertNotSame([], $targets);
        static::assertSame([], array_values(array_diff($targets, $functions)));
    }

    public function test_every_redirect_target_is_a_built_page(): void
    {
        $client = self::createClient();
        $built = [];

        foreach ([
            '/sitemap.examples.xml',
            '/sitemap.default.xml',
            '/sitemap.guides.xml',
            '/sitemap.documentation.xml',
        ] as $sitemap) {
            $client->request('GET', $sitemap);
            preg_match_all('#<loc>([^<]+)</loc>#', type_string()->assert($client->getResponse()->getContent()), $locs);
            $built = [
                ...$built,
                ...array_map(static fn(string $loc): string => (string) parse_url($loc, PHP_URL_PATH), $locs[1]),
            ];
        }

        $paths = array_map(
            static fn(string $line): string => explode('#', explode(',', $line, 2)[1], 2)[0],
            array_slice(file(self::MAP, FILE_IGNORE_NEW_LINES) ?: [], 1),
        );

        static::assertSame(
            [],
            array_values(array_filter($paths, static fn(string $path): bool => !in_array($path, $built, true))),
        );
    }

    public function test_sources_are_unique_and_not_built(): void
    {
        $client = self::createClient();
        $built = [];

        foreach ([
            '/sitemap.examples.xml',
            '/sitemap.default.xml',
            '/sitemap.guides.xml',
            '/sitemap.documentation.xml',
        ] as $sitemap) {
            $client->request('GET', $sitemap);
            preg_match_all('#<loc>([^<]+)</loc>#', type_string()->assert($client->getResponse()->getContent()), $locs);
            $built = [
                ...$built,
                ...array_map(static fn(string $loc): string => (string) parse_url($loc, PHP_URL_PATH), $locs[1]),
            ];
        }

        $sources = array_map(
            static fn(string $line): string => explode(',', $line, 2)[0],
            array_slice(file(self::MAP, FILE_IGNORE_NEW_LINES) ?: [], 1),
        );

        static::assertSame(
            [],
            array_keys(array_filter(array_count_values($sources), static fn(int $count): bool => $count > 1)),
        );
        static::assertSame([], array_values(array_intersect($sources, $built)));
    }

    public function test_the_map_has_989_rows(): void
    {
        static::assertCount(989, array_slice(file(self::MAP, FILE_IGNORE_NEW_LINES) ?: [], 1));
    }

    #[Override]
    protected static function getKernelClass(): string
    {
        return Kernel::class;
    }
}
