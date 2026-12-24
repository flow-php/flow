<?php

declare(strict_types=1);

namespace Flow\ETL\Tests\Context;

use Flow\Filesystem\Filesystem;
use Flow\Filesystem\Path;
use RecursiveDirectoryIterator;
use RecursiveIteratorIterator;
use SplFileInfo;

use function Flow\Filesystem\DSL\native_local_filesystem;
use function Flow\Filesystem\DSL\path;
use function is_dir;
use function ksort;
use function sort;
use function str_starts_with;

final class WrittenFiles
{
    /**
     * @return array<string, string> the content of the files at $glob, by uri, sorted
     */
    public static function contents(Filesystem $filesystem, string $glob): array
    {
        $files = [];

        foreach ($filesystem->list(path($glob)) as $status) {
            if ($status->isFile()) {
                $files[$status->path->uri()] = $filesystem->readFrom($status->path)->content();
            }
        }

        ksort($files);

        return $files;
    }

    /**
     * @return list<string> the files under $directory, relative, sorted
     */
    public static function under(Path $directory): array
    {
        $files = [];

        foreach (native_local_filesystem()->list($directory->suffix('/**/*')) as $status) {
            if ($status->isFile()) {
                $files[] = $status->path->relativeTo($directory);
            }
        }

        sort($files);

        return $files;
    }

    /**
     * @return list<string> every temporary output directory under $root, at any depth, relative, sorted
     */
    public static function temporaryOutputs(Path $root): array
    {
        if (!is_dir($root->path())) {
            return [];
        }

        $directories = [];
        $entries = new RecursiveIteratorIterator(
            new RecursiveDirectoryIterator($root->path(), RecursiveDirectoryIterator::SKIP_DOTS),
            RecursiveIteratorIterator::SELF_FIRST,
        );

        foreach ($entries as $entry) {
            if (
                $entry instanceof SplFileInfo
                && $entry->isDir()
                && str_starts_with($entry->getFilename(), '.flow-tmp-')
            ) {
                $directories[] = path($entry->getPathname())->relativeTo($root);
            }
        }

        sort($directories);

        return $directories;
    }
}
