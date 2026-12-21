<?php

declare(strict_types=1);

namespace Flow\Website\Tests\Integration;

use Flow\Website\Kernel;
use Flow\Website\Service\Documentation\ApiReference;
use Flow\Website\Service\Manifest\Manifest;
use Override;
use RecursiveDirectoryIterator;
use RecursiveIteratorIterator;
use SplFileInfo;
use Symfony\Bundle\FrameworkBundle\KernelBrowser;
use Symfony\Bundle\FrameworkBundle\Test\WebTestCase;

use function array_column;
use function array_filter;
use function array_key_exists;
use function array_keys;
use function array_map;
use function array_slice;
use function array_unique;
use function array_values;
use function explode;
use function file;
use function file_exists;
use function file_get_contents;
use function Flow\Types\DSL\type_instance_of;
use function Flow\Types\DSL\type_list;
use function Flow\Types\DSL\type_map;
use function Flow\Types\DSL\type_string;
use function in_array;
use function mb_strtolower;
use function preg_match_all;
use function str_getcsv;
use function str_replace;

final class ApiReferenceLinksTest extends WebTestCase
{
    #[Override]
    protected static function getKernelClass(): string
    {
        return Kernel::class;
    }

    public function test_every_manifest_link_resolves(): void
    {
        $client = self::createClient();
        $links = [];

        foreach (new Manifest($this->rootDir() . '/manifest.json')->all() as $packageName => $package) {
            if (array_key_exists('api', type_map(type_string(), type_string())->assert($package['links'] ?? []))) {
                $links[] = (string) type_instance_of(ApiReference::class)
                    ->assert(self::getContainer()->get(ApiReference::class))
                    ->address($packageName);
            }
        }

        static::assertSame([], $this->unresolved($client, $links));
    }

    public function test_every_manifest_technology_has_an_icon(): void
    {
        $missing = [];

        foreach (new Manifest($this->rootDir() . '/manifest.json')->all() as $packageName => $package) {
            foreach (type_list(type_string())->assert($package['technologies'] ?? []) as $technology) {
                if (!file_exists(
                    $this->rootDir()
                    . '/web/landing/templates/tag_icons/'
                    . str_replace(' ', '-', mb_strtolower($technology))
                    . '.svg',
                )) {
                    $missing[] = $packageName . ': ' . $technology;
                }
            }
        }

        static::assertSame(
            [],
            $missing,
            'Each technology in manifest.json needs web/landing/templates/tag_icons/<label, lower case, dashes>.svg.',
        );
    }

    public function test_every_markdown_api_link_resolves(): void
    {
        $client = self::createClient();
        $links = [];

        foreach (new RecursiveIteratorIterator(
            new RecursiveDirectoryIterator($this->rootDir() . '/documentation'),
        ) as $file) {
            if ($file instanceof SplFileInfo && $file->getExtension() === 'md') {
                preg_match_all(
                    '#\]\((/documentation/api/[^)\s]*)\)#',
                    (string) file_get_contents($file->getPathname()),
                    $matches,
                );
                $links = [...$links, ...$matches[1]];
            }
        }

        static::assertSame([], $this->unresolved($client, array_values(array_unique($links))));
    }

    /**
     * @param list<string> $links
     *
     * @return list<string>
     */
    public function unresolved(KernelBrowser $client, array $links): array
    {
        $client->followRedirects();
        $redirects = array_column(
            array_map(
                static fn(string $row): array => str_getcsv($row, escape: ''),
                array_slice(
                    type_list(type_string())
                        ->assert(file(
                            $this->rootDir() . '/terraform/cloudflare/redirects.csv',
                            FILE_IGNORE_NEW_LINES | FILE_SKIP_EMPTY_LINES,
                        )),
                    1,
                ),
            ),
            1,
            0,
        );

        return array_values(array_filter($links, static function (string $link) use ($client, $redirects): bool {
            $path = explode('#', $link)[0];

            if (in_array($path, array_keys($redirects), true)) {
                return false;
            }

            $client->request('GET', $path);

            return $client->getResponse()->getStatusCode() !== 200;
        }));
    }

    public function rootDir(): string
    {
        return type_string()->assert(static::getContainer()->getParameter('flow_root_dir'));
    }
}
