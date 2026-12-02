<?php

declare(strict_types=1);

namespace Flow\Website\Tests\Integration;

use FilesystemIterator;
use Flow\Website\Service\Examples\ExampleMeta;
use Generator;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;
use RecursiveDirectoryIterator;
use RecursiveIteratorIterator;
use SplFileInfo;

use function array_filter;
use function array_map;
use function array_unique;
use function dirname;
use function file_exists;
use function glob;
use function iterator_to_array;
use function mb_strlen;
use function mb_substr;

final class ExampleCorpusMetaTest extends TestCase
{
    public static function example_directories(): Generator
    {
        $root = dirname(__DIR__, 5) . '/content/examples/topics';
        /** @var iterable<SplFileInfo> $found */
        $found = new RecursiveIteratorIterator(new RecursiveDirectoryIterator($root, FilesystemIterator::SKIP_DOTS));

        foreach ($found as $file) {
            if ($file->getFilename() === '_meta.yaml') {
                $directory = dirname($file->getPathname());

                yield mb_substr($directory, mb_strlen($root) + 1) => [$directory];
            }
        }
    }

    /**
     * @return Generator<string, array{string}>
     */
    public static function example_folders(): Generator
    {
        foreach (self::topic_folders() as [$topic]) {
            foreach (glob($topic . '/*', GLOB_ONLYDIR) ?: [] as $example) {
                yield mb_substr($example, mb_strlen(dirname($topic)) + 1) => [$example];
            }
        }
    }

    /**
     * @return Generator<string, array{string}>
     */
    public static function option_folders(): Generator
    {
        foreach (self::example_folders() as $name => [$example]) {
            if (file_exists($example . '/code.php')) {
                continue;
            }

            foreach (glob($example . '/*/code.php') ?: [] as $code) {
                yield $name . '/' . mb_substr(dirname($code), mb_strlen($example) + 1) => [dirname($code)];
            }
        }
    }

    /**
     * @return Generator<string, array{string}>
     */
    public static function topic_folders(): Generator
    {
        $root = dirname(__DIR__, 5) . '/content/examples/topics';

        foreach (glob($root . '/*', GLOB_ONLYDIR) ?: [] as $topic) {
            yield mb_substr($topic, mb_strlen($root) + 1) => [$topic];
        }
    }

    #[DataProvider('example_folders')]
    public function test_every_example_has_title_and_summary(string $directory): void
    {
        $meta = ExampleMeta::fromDirectory($directory);

        static::assertNotNull($meta->title);
        static::assertNotNull($meta->summary);
    }

    #[DataProvider('example_directories')]
    public function test_every_meta_file_in_the_corpus_is_valid(string $directory): void
    {
        static::assertNotSame(99, ExampleMeta::fromDirectory($directory)->priority);
    }

    #[DataProvider('option_folders')]
    public function test_every_option_has_title_and_summary(string $directory): void
    {
        $meta = ExampleMeta::fromDirectory($directory);

        static::assertNotNull($meta->title);
        static::assertNotNull($meta->summary);
    }

    #[DataProvider('topic_folders')]
    public function test_every_topic_has_an_action(string $directory): void
    {
        static::assertNotNull(ExampleMeta::fromDirectory($directory)->action);
    }

    #[DataProvider('option_folders')]
    public function test_options_have_no_tags(string $directory): void
    {
        static::assertSame([], ExampleMeta::fromDirectory($directory)->tags);
    }

    public function test_summaries_are_unique(): void
    {
        $summaries = array_filter(array_map(
            static fn(array $folder): ?string => ExampleMeta::fromDirectory($folder[0])->summary,
            [...iterator_to_array(self::example_folders()), ...iterator_to_array(self::option_folders())],
        ));

        static::assertSame($summaries, array_unique($summaries));
    }

    public function test_titles_are_unique(): void
    {
        $titles = array_filter(array_map(
            static fn(array $folder): ?string => ExampleMeta::fromDirectory($folder[0])->title,
            [...iterator_to_array(self::example_folders()), ...iterator_to_array(self::option_folders())],
        ));

        static::assertSame($titles, array_unique($titles));
    }
}
