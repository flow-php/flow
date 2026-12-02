<?php

declare(strict_types=1);

namespace Flow\Website\Service;

use FilesystemIterator;
use Flow\Website\Service\Examples\ExampleMeta;
use Flow\Website\Service\Examples\ExampleNotFound;
use RecursiveDirectoryIterator;
use RecursiveIteratorIterator;
use RuntimeException;
use SplFileInfo;

use function array_diff;
use function array_keys;
use function array_map;
use function array_values;
use function asort;
use function count;
use function current;
use function file_exists;
use function file_get_contents;
use function Flow\Types\DSL\type_instance_of;
use function Flow\Types\DSL\type_list;
use function Flow\Types\DSL\type_string;
use function is_dir;
use function is_file;
use function realpath;
use function reset;
use function scandir;
use function sprintf;
use function str_replace;

final readonly class Examples
{
    public function __construct(
        private string $examplesPath,
    ) {}

    /**
     * @throws ExampleNotFound
     *
     * @return list<array{topic: string, example: string, route: array{name: string, arguments: array<string, string>}, title: string, summary: string, actions: list<string>, tags: list<string>, variants: list<array{option: string, label: ?string, route: array{name: string, arguments: array<string, string>}}>}>
     */
    public function cards(): array
    {
        $cards = [];

        foreach ($this->topics() as $topic) {
            $topicMeta = $this->meta($topic);

            foreach ($this->examples($topic) as $example) {
                $exampleMeta = $this->meta($topic, $example);
                $variants = array_values(array_map(
                    fn(string $option): array => [
                        'option' => $option,
                        'label' => $this->meta($topic, $example, $option)->label,
                        'route' => [
                            'name' => 'example_option',
                            'arguments' => ['topic' => $topic, 'example' => $example, 'option' => $option],
                        ],
                    ],
                    $this->options($topic, $example),
                ));

                $cards[] = [
                    'topic' => $topic,
                    'example' => $example,
                    'route' => $variants === []
                        ? ['name' => 'example', 'arguments' => ['topic' => $topic, 'example' => $example]]
                        : $variants[0]['route'],
                    'title' => type_string()->assert($exampleMeta->title),
                    'summary' => type_string()->assert($exampleMeta->summary),
                    'actions' => [type_string()->assert($topicMeta->action)],
                    'tags' => $exampleMeta->tags,
                    'variants' => $variants,
                ];
            }
        }

        return $cards;
    }

    /**
     * @throws ExampleNotFound
     */
    public function code(string $topic, string $example, ?string $option = null): string
    {
        if ($option !== null) {
            $path = sprintf('%s/topics/%s/%s/%s/code.php', realpath($this->examplesPath), $topic, $example, $option);
        } elseif ($this->hasOptions($topic, $example)) {
            $options = $this->options($topic, $example);

            if (0 === count($options)) {
                throw ExampleNotFound::example($topic, $example);
            }
            $firstOption = current($options);
            $path = sprintf(
                '%s/topics/%s/%s/%s/code.php',
                realpath($this->examplesPath),
                $topic,
                $example,
                $firstOption,
            );
        } else {
            $path = sprintf('%s/topics/%s/%s/code.php', realpath($this->examplesPath), $topic, $example);
        }

        if (false === file_exists($path)) {
            throw $option !== null
                ? ExampleNotFound::option($topic, $example, $option)
                : ExampleNotFound::example($topic, $example);
        }

        return type_string()->assert(file_get_contents($path));
    }

    /**
     * Returns the filesystem path for a data file in an example's input directory.
     */
    public function dataFilePath(string $topic, string $example, string $relativePath, ?string $option = null): ?string
    {
        $basePath = $this->examplePath($topic, $example, $option);
        $filePath = $basePath . '/' . $relativePath;

        if (!file_exists($filePath) || !is_file($filePath)) {
            return null;
        }

        return $filePath;
    }

    /**
     * Returns a map of virtual paths to filesystem paths for data files in an example's input directory.
     *
     * @return array<string, string> Map of virtual path (e.g., 'input/dataset.csv') to relative filesystem path
     */
    public function dataFiles(string $topic, string $example, ?string $option = null): array
    {
        $basePath = $this->examplePath($topic, $example, $option);
        $inputDir = $basePath . '/input';

        if (!is_dir($inputDir)) {
            return [];
        }

        $files = [];
        $iterator = new RecursiveIteratorIterator(
            new RecursiveDirectoryIterator($inputDir, FilesystemIterator::SKIP_DOTS),
            RecursiveIteratorIterator::LEAVES_ONLY,
        );

        foreach ($iterator as $file) {
            $file = type_instance_of(SplFileInfo::class)->assert($file);

            if ($file->isFile()) {
                $virtualPath = str_replace($basePath . '/', '', $file->getPathname());
                $files[$virtualPath] = $virtualPath;
            }
        }

        return $files;
    }

    public function description(string $topic, string $example, ?string $option = null): ?string
    {
        // For 2-level examples (no options), return directly without merge logic
        if (!$this->hasOptions($topic, $example)) {
            $path = sprintf('%s/topics/%s/%s/description.md', realpath($this->examplesPath), $topic, $example);

            return file_exists($path) ? type_string()->assert(file_get_contents($path)) : null;
        }

        // For 3-level examples, check for example-level description
        $exampleLevelPath = sprintf('%s/topics/%s/%s/description.md', realpath($this->examplesPath), $topic, $example);
        $exampleDescription = file_exists($exampleLevelPath)
            ? type_string()->assert(file_get_contents($exampleLevelPath))
            : null;

        // Get option-level description
        if (null === $option) {
            $option = $this->firstOption($topic, $example);
        }

        $optionPath = sprintf(
            '%s/topics/%s/%s/%s/description.md',
            realpath($this->examplesPath),
            $topic,
            $example,
            $option,
        );
        $optionDescription = file_exists($optionPath) ? type_string()->assert(file_get_contents($optionPath)) : null;

        // Merge descriptions with horizontal rule separator
        if (null !== $exampleDescription && null !== $optionDescription) {
            return $exampleDescription . "\n\n---\n\n" . $optionDescription;
        }

        return $exampleDescription ?? $optionDescription;
    }

    public function documentation(string $topic, string $example, ?string $option = null): ?string
    {
        if ($option !== null) {
            $path = sprintf(
                '%s/topics/%s/%s/%s/documentation.md',
                realpath($this->examplesPath),
                $topic,
                $example,
                $option,
            );
        } elseif ($this->hasOptions($topic, $example)) {
            $options = $this->options($topic, $example);

            if (0 === count($options)) {
                return null;
            }
            $firstOption = current($options);
            $path = sprintf(
                '%s/topics/%s/%s/%s/documentation.md',
                realpath($this->examplesPath),
                $topic,
                $example,
                $firstOption,
            );
        } else {
            $path = sprintf('%s/topics/%s/%s/documentation.md', realpath($this->examplesPath), $topic, $example);
        }

        if (false === file_exists($path)) {
            return null;
        }

        return type_string()->assert(file_get_contents($path));
    }

    /**
     * @throws ExampleNotFound
     *
     * @return array<string>
     */
    public function examples(string $topic): array
    {
        $path = sprintf('%s/topics/%s', realpath($this->examplesPath), $topic);

        if (false === file_exists($path)) {
            throw ExampleNotFound::topic($topic);
        }

        // an example is always a directory; a loose file beside them (a topic-level description.md,
        // say) would otherwise be walked as one and scandir() would return false on it
        $examples = array_values(array_filter(
            array_diff(type_list(type_string())->assert(scandir($path)), ['..', '.']),
            fn(string $name): bool => is_dir(sprintf('%s/%s', $path, $name)),
        ));

        if (0 === count($examples)) {
            throw new RuntimeException(sprintf(
                'Topic "%s" doesn\'t have any example, there should be at least one example in path "%s".',
                $topic,
                $path,
            ));
        }

        $priorities = [];

        foreach ($examples as $example) {
            $priorities[$example] = $this->meta($topic, $example)->priority;
        }

        asort($priorities);

        foreach (array_keys($priorities) as $example) {
            if ($this->meta($topic, $example)->hidden) {
                unset($priorities[$example]);
            }
        }

        return array_keys($priorities);
    }

    /**
     * @return array<string, array{name: string, arguments: array<string, bool|int|string>, label: ?string, tags: list<string>}>
     */
    public function examplesNavigation(string $topic): array
    {
        $navigation = [];

        foreach ($this->topics() as $nextTopic) {
            if ($nextTopic !== $topic) {
                continue;
            }

            $examples = $this->examples($nextTopic);

            foreach ($examples as $nextExample) {
                $options = $this->options($nextTopic, $nextExample);
                $meta = $this->meta($nextTopic, $nextExample);

                if (count($options) > 0) {
                    $firstOption = type_string()->assert(reset($options));
                    $navigation[$nextExample] = [
                        'name' => 'example_option',
                        'arguments' => ['topic' => $nextTopic, 'example' => $nextExample, 'option' => $firstOption],
                        'label' => $meta->label,
                        'tags' => $meta->tags,
                    ];
                } else {
                    $navigation[$nextExample] = [
                        'name' => 'example',
                        'arguments' => ['topic' => $nextTopic, 'example' => $nextExample],
                        'label' => $meta->label,
                        'tags' => $meta->tags,
                    ];
                }
            }
        }

        return $navigation;
    }

    /**
     * @throws ExampleNotFound
     */
    public function firstOption(string $topic, string $example): ?string
    {
        $options = $this->options($topic, $example);

        return count($options) > 0 ? type_string()->assert(reset($options)) : null;
    }

    /**
     * @throws ExampleNotFound
     */
    public function meta(string $topic, ?string $example = null, ?string $option = null): ExampleMeta
    {
        $path = sprintf('%s/topics/%s', realpath($this->examplesPath), $topic);

        if ($example !== null) {
            $path .= '/' . $example;
        }

        if ($option !== null) {
            $path .= '/' . $option;
        }

        if (!is_dir($path)) {
            throw match (true) {
                $example === null => ExampleNotFound::topic($topic),
                $option === null => ExampleNotFound::example($topic, $example),
                default => ExampleNotFound::option($topic, $example, $option),
            };
        }

        return ExampleMeta::fromDirectory($path);
    }

    /**
     * Returns all visible options for a given example, sorted by priority.
     * Returns empty array if example is standalone (2-level structure).
     *
     * @throws ExampleNotFound
     *
     * @return array<string>
     */
    public function options(string $topic, string $example): array
    {
        $path = sprintf('%s/topics/%s/%s', realpath($this->examplesPath), $topic, $example);

        if (false === file_exists($path)) {
            throw ExampleNotFound::example($topic, $example);
        }

        if (file_exists(sprintf('%s/code.php', $path))) {
            return [];
        }

        $items = array_values(array_diff(type_list(type_string())->assert(scandir($path)), [
            '..',
            '.',
            '.gitignore',
            '_meta.yaml',
        ]));
        $options = [];

        foreach ($items as $item) {
            $itemPath = sprintf('%s/%s', $path, $item);

            if (is_dir($itemPath) && file_exists(sprintf('%s/code.php', $itemPath))) {
                $options[] = $item;
            }
        }

        if (0 === count($options)) {
            return [];
        }

        $priorities = [];

        foreach ($options as $option) {
            $priorities[$option] = $this->meta($topic, $example, $option)->priority;
        }

        asort($priorities);

        foreach (array_keys($priorities) as $option) {
            if ($this->meta($topic, $example, $option)->hidden) {
                unset($priorities[$option]);
            }
        }

        return array_keys($priorities);
    }

    /**
     * @return array<string, array{name: string, arguments: array<string, bool|int|string>, label: ?string}>
     */
    public function optionsNavigation(string $topic, string $example): array
    {
        $navigation = [];

        foreach ($this->topics() as $nextTopic) {
            if ($nextTopic !== $topic) {
                continue;
            }

            $examples = $this->examples($nextTopic);

            foreach ($examples as $nextExample) {
                if ($nextExample !== $example) {
                    continue;
                }

                $options = $this->options($nextTopic, $nextExample);

                foreach ($options as $nextOption) {
                    $navigation[$nextOption] = [
                        'name' => 'example_option',
                        'arguments' => ['topic' => $nextTopic, 'example' => $example, 'option' => $nextOption],
                        'label' => $this->meta($nextTopic, $example, $nextOption)->label,
                    ];
                }
            }
        }

        return $navigation;
    }

    /**
     * @return array{name: string, arguments: array<string, string>}
     */
    public function playgroundUrl(string $topic, string $example, ?string $option = null): array
    {
        if ($option !== null) {
            return [
                'name' => 'example_option_playground',
                'arguments' => [
                    'topic' => $topic,
                    'example' => $example,
                    'option' => $option,
                ],
            ];
        }

        return [
            'name' => 'example_playground',
            'arguments' => [
                'topic' => $topic,
                'example' => $example,
            ],
        ];
    }

    /**
     * @return array<string>
     */
    public function topics(): array
    {
        $path = sprintf('%s/topics', realpath($this->examplesPath));

        if (false === file_exists($path)) {
            throw new RuntimeException(sprintf(
                'Topics root directory doesn\'t exists, it should be located in path: "%s".',
                $path,
            ));
        }

        $topics = array_values(array_diff(type_list(type_string())->assert(scandir($path)), ['..', '.']));

        if (0 === count($topics)) {
            throw new RuntimeException(sprintf(
                'Topics root directory doesn\'t have any topic, there should be at least one topic in path "%s".',
                $path,
            ));
        }

        $priorities = [];

        foreach ($topics as $topic) {
            $priorities[$topic] = $this->meta($topic)->priority;
        }

        asort($priorities);

        foreach (array_keys($priorities) as $topic) {
            if ($this->meta($topic)->hidden) {
                unset($priorities[$topic]);
            }
        }

        return array_keys($priorities);
    }

    /**
     * @return array<string, array{name: string, arguments: array<string, bool|int|string>, label: ?string, count: int}>
     */
    public function topicsNavigation(): array
    {
        $navigation = [];

        foreach ($this->topics() as $topic) {
            $examples = $this->examples($topic);
            $firstExample = type_string()->assert(reset($examples));

            $options = $this->options($topic, $firstExample);

            if (count($options) > 0) {
                $firstOption = type_string()->assert(reset($options));
                $navigation[$topic] = [
                    'name' => 'example_option',
                    'arguments' => ['topic' => $topic, 'example' => $firstExample, 'option' => $firstOption],
                    'label' => $this->meta($topic)->action,
                    'count' => count($examples),
                ];
            } else {
                $navigation[$topic] = [
                    'name' => 'example',
                    'arguments' => ['topic' => $topic, 'example' => $firstExample],
                    'label' => $this->meta($topic)->action,
                    'count' => count($examples),
                ];
            }
        }

        return $navigation;
    }

    private function examplePath(string $topic, string $example, ?string $option = null): string
    {
        if ($option !== null) {
            return sprintf('%s/topics/%s/%s/%s', realpath($this->examplesPath), $topic, $example, $option);
        }

        if ($this->hasOptions($topic, $example)) {
            $options = $this->options($topic, $example);

            if (0 === count($options)) {
                throw ExampleNotFound::example($topic, $example);
            }

            $firstOption = current($options);

            return sprintf('%s/topics/%s/%s/%s', realpath($this->examplesPath), $topic, $example, $firstOption);
        }

        return sprintf('%s/topics/%s/%s', realpath($this->examplesPath), $topic, $example);
    }

    private function hasOptions(string $topic, string $example): bool
    {
        $path = sprintf('%s/topics/%s/%s', realpath($this->examplesPath), $topic, $example);

        if (file_exists(sprintf('%s/code.php', $path))) {
            return false;
        }

        if (!file_exists($path)) {
            return false;
        }

        $items = type_list(type_string())->assert(scandir($path));

        if (count($items)) {
            foreach ($items as $item) {
                if ($item === '.' || $item === '..') {
                    continue;
                }

                $itemPath = sprintf('%s/%s', $path, $item);

                if (is_dir($itemPath) && file_exists(sprintf('%s/code.php', $itemPath))) {
                    return true;
                }
            }
        }

        return false;
    }
}
