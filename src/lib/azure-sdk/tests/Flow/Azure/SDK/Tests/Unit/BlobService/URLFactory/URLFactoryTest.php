<?php

declare(strict_types=1);

namespace Flow\Azure\SDK\Tests\Unit\BlobService\URLFactory;

use Flow\Azure\SDK\BlobService\Configuration;
use Flow\Azure\SDK\BlobService\URLFactory\AzureURLFactory;
use Flow\Azure\SDK\BlobService\URLFactory\AzuriteURLFactory;
use Flow\Azure\SDK\URLFactory;
use Generator;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;

final class URLFactoryTest extends TestCase
{
    /**
     * @return list<array{factory: URLFactory}>
     */
    public static function factoryProvider(): array
    {
        return [
            ['factory' => new AzureURLFactory()],
            ['factory' => new AzuriteURLFactory()],
        ];
    }

    /**
     * @return Generator<string, array{URLFactory, string, string}>
     */
    public static function blobNames(): Generator
    {
        $names = [
            ['a b',            'a%20b'],
            ['a?b',            'a%3Fb'],
            ['a#b',            'a%23b'],
            ['a%41',           'a%2541'],
            ['a%b',            'a%25b'],
            ['a+b',            'a%2Bb'],
            ['k=v',            'k%3Dv'],
            ['zażółć',         'za%C5%BC%C3%B3%C5%82%C4%87'],
            ['dir/file.csv',   'dir/file.csv'],
            ['/dir/file.csv/', 'dir/file.csv'],
            ['k=v/a b.csv',    'k%3Dv/a%20b.csv'],
            ['0',              '0'],
        ];

        foreach (self::factoryProvider() as ['factory' => $factory]) {
            foreach ($names as [$name, $encoded]) {
                yield $factory::class . ' ' . $name => [$factory, $name, $encoded];
            }
        }
    }

    /**
     * @return Generator<string, array{URLFactory, ?string}>
     */
    public static function containerPaths(): Generator
    {
        foreach (self::factoryProvider() as ['factory' => $factory]) {
            yield $factory::class . ' null' => [$factory, null];
            yield $factory::class . ' empty' => [$factory, ''];
            yield $factory::class . ' slash' => [$factory, '/'];
        }
    }

    #[DataProvider('blobNames')]
    public function test_blob_name_is_url_encoded_per_segment(URLFactory $factory, string $name, string $encoded): void
    {
        static::assertStringEndsWith('/container/' . $encoded, $factory->create(
            new Configuration('account', 'container'),
            $name,
        ));
    }

    #[DataProvider('containerPaths')]
    public function test_path_without_a_blob_name_is_the_container_url(URLFactory $factory, ?string $path): void
    {
        static::assertStringEndsWith('/container', $factory->create(new Configuration('account', 'container'), $path));
    }

    #[DataProvider('factoryProvider')]
    public function test_creating_get_url_with_array_query_parameters(URLFactory $factory): void
    {
        $configuration = new Configuration('account', 'container');

        $url = $factory->create($configuration, null, ['foo' => ['biz', 'bar']]);

        static::assertStringEndsWith('?foo%5B0%5D=biz&foo%5B1%5D=bar', $url);
    }

    #[DataProvider('factoryProvider')]
    public function test_creating_get_url_with_query_parameters(URLFactory $factory): void
    {
        $configuration = new Configuration('account', 'container');

        $url = $factory->create($configuration, null, ['foo' => 'bar']);

        static::assertStringEndsWith('?foo=bar', $url);
    }

    #[DataProvider('factoryProvider')]
    public function test_creating_get_url_without_query_parameters(URLFactory $factory): void
    {
        $configuration = new Configuration('account', 'container');

        $url = $factory->create($configuration);

        static::assertStringNotContainsString('?', $url);
    }
}
