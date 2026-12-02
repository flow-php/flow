<?php

declare(strict_types=1);

namespace Flow\Website\Service\Examples;

use Symfony\Component\Yaml\Yaml;

use function array_is_list;
use function array_key_exists;
use function file_exists;
use function file_get_contents;
use function implode;
use function in_array;
use function is_array;
use function is_string;
use function mb_strlen;
use function sprintf;
use function trim;

final readonly class ExampleMeta
{
    private const TOP_LEVEL = ['priority', 'hidden', 'run', 'action', 'title', 'summary', 'tags', 'label'];

    private const RUN = ['skip'];

    private const DEFAULT_PRIORITY = 99;

    private const ACTION_MAX = 20;

    private const TITLE_MAX = 60;

    private const LABEL_MAX = 30;

    private const SUMMARY_MIN = 70;

    private const SUMMARY_MAX = 155;

    /**
     * @param list<string> $tags
     */
    public function __construct(
        public int $priority,
        public bool $hidden,
        public ?string $skipReason,
        public ?string $action = null,
        public ?string $title = null,
        public ?string $summary = null,
        public array $tags = [],
        public ?string $label = null,
    ) {}

    /**
     * @throws InvalidExampleMetaException
     */
    public static function fromDirectory(string $directory): self
    {
        $path = $directory . '/_meta.yaml';

        if (!file_exists($path)) {
            return new self(self::DEFAULT_PRIORITY, false, null);
        }

        /** @var mixed $meta */
        $meta = Yaml::parse((string) file_get_contents($path));

        if ($meta === null) {
            return new self(self::DEFAULT_PRIORITY, false, null);
        }

        if (!is_array($meta)) {
            throw InvalidExampleMetaException::badValue($path, '<root>', 'a map');
        }

        foreach ($meta as $key => $_value) {
            if (!is_string($key) || !in_array($key, self::TOP_LEVEL, true)) {
                throw InvalidExampleMetaException::unknownKey($path, (string) $key, implode(', ', self::TOP_LEVEL));
            }
        }

        return new self(
            self::priorityOf($path, $meta),
            self::hiddenOf($path, $meta),
            self::skipReasonOf($path, $meta),
            self::actionOf($path, $meta),
            self::titleOf($path, $meta),
            self::summaryOf($path, $meta),
            self::tagsOf($path, $meta),
            self::labelOf($path, $meta),
        );
    }

    /**
     * @param array<array-key, mixed> $meta
     */
    private static function actionOf(string $path, array $meta): ?string
    {
        /** @var mixed $action */
        $action = $meta['action'] ?? null;

        if ($action === null) {
            return null;
        }

        if (!is_string($action) || trim($action) === '' || mb_strlen($action) > self::ACTION_MAX) {
            throw InvalidExampleMetaException::badValue(
                $path,
                'action',
                sprintf('a non-empty string of at most %d characters', self::ACTION_MAX),
            );
        }

        return $action;
    }

    /**
     * @param array<array-key, mixed> $meta
     */
    private static function hiddenOf(string $path, array $meta): bool
    {
        /** @var mixed $hidden */
        $hidden = $meta['hidden'] ?? false;

        if (!is_bool($hidden)) {
            throw InvalidExampleMetaException::badValue($path, 'hidden', 'a boolean');
        }

        return $hidden;
    }

    /**
     * @param array<array-key, mixed> $meta
     */
    private static function labelOf(string $path, array $meta): ?string
    {
        /** @var mixed $label */
        $label = $meta['label'] ?? null;

        if ($label === null) {
            return null;
        }

        if (!is_string($label) || trim($label) === '' || mb_strlen($label) > self::LABEL_MAX) {
            throw InvalidExampleMetaException::badValue(
                $path,
                'label',
                sprintf('a non-empty string of at most %d characters', self::LABEL_MAX),
            );
        }

        return $label;
    }

    /**
     * 99 is the fallback for an example with no _meta.yaml, so leaving it there means the example
     * sorts alphabetically by accident rather than in the order a reader should meet it.
     *
     * @param array<array-key, mixed> $meta
     */
    private static function priorityOf(string $path, array $meta): int
    {
        /** @var mixed $priority */
        $priority = $meta['priority'] ?? self::DEFAULT_PRIORITY;

        if (!is_int($priority) || $priority === self::DEFAULT_PRIORITY) {
            throw InvalidExampleMetaException::badValue($path, 'priority', 'an integer other than 99');
        }

        return $priority;
    }

    /**
     * @param array<array-key, mixed> $meta
     */
    private static function skipReasonOf(string $path, array $meta): ?string
    {
        if (!array_key_exists('run', $meta)) {
            return null;
        }

        /** @var mixed $run */
        $run = $meta['run'];

        if (!is_array($run)) {
            throw InvalidExampleMetaException::badValue($path, 'run', 'a map');
        }

        foreach ($run as $key => $_value) {
            if (!is_string($key) || !in_array($key, self::RUN, true)) {
                throw InvalidExampleMetaException::unknownKey($path, 'run.' . (string) $key, implode(', ', self::RUN));
            }
        }

        if (!array_key_exists('skip', $run)) {
            return null;
        }

        /** @var mixed $skip */
        $skip = $run['skip'];

        if (!is_string($skip) || trim($skip) === '') {
            throw InvalidExampleMetaException::badValue($path, 'run.skip', 'a non-empty string');
        }

        return $skip;
    }

    /**
     * @param array<array-key, mixed> $meta
     */
    private static function summaryOf(string $path, array $meta): ?string
    {
        /** @var mixed $summary */
        $summary = $meta['summary'] ?? null;

        if ($summary === null) {
            return null;
        }

        if (
            !is_string($summary)
            || mb_strlen($summary) < self::SUMMARY_MIN
            || mb_strlen($summary) > self::SUMMARY_MAX
        ) {
            throw InvalidExampleMetaException::badValue(
                $path,
                'summary',
                sprintf('a string of %d to %d characters', self::SUMMARY_MIN, self::SUMMARY_MAX),
            );
        }

        return $summary;
    }

    /**
     * @param array<array-key, mixed> $meta
     *
     * @return list<string>
     */
    private static function tagsOf(string $path, array $meta): array
    {
        /** @var mixed $tags */
        $tags = $meta['tags'] ?? [];

        if (!is_array($tags) || !array_is_list($tags)) {
            throw InvalidExampleMetaException::badValue($path, 'tags', 'a list of distinct non-empty strings');
        }

        $strings = [];

        /** @var mixed $tag */
        foreach ($tags as $tag) {
            if (!is_string($tag) || trim($tag) === '' || in_array($tag, $strings, true)) {
                throw InvalidExampleMetaException::badValue($path, 'tags', 'a list of distinct non-empty strings');
            }

            $strings[] = $tag;
        }

        return $strings;
    }

    /**
     * @param array<array-key, mixed> $meta
     */
    private static function titleOf(string $path, array $meta): ?string
    {
        /** @var mixed $title */
        $title = $meta['title'] ?? null;

        if ($title === null) {
            return null;
        }

        if (!is_string($title) || trim($title) === '' || mb_strlen($title) > self::TITLE_MAX) {
            throw InvalidExampleMetaException::badValue(
                $path,
                'title',
                sprintf('a non-empty string of at most %d characters', self::TITLE_MAX),
            );
        }

        return $title;
    }
}
