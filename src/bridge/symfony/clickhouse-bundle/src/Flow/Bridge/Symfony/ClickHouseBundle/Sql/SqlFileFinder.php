<?php

declare(strict_types=1);

namespace Flow\Bridge\Symfony\ClickHouseBundle\Sql;

use Flow\Filesystem\Filesystem;
use Flow\Filesystem\Path;

final readonly class SqlFileFinder
{
    public function __construct(
        private Filesystem $filesystem,
    ) {}

    /**
     * @param Path $path a file, a directory with its subdirectories, or a glob pattern
     *
     * @return list<Path>
     */
    public function find(Path $path): array
    {
        if ($this->filesystem->status($path)?->isDirectory() === true) {
            $path = $path->suffix('/**/*.sql');
        }

        $files = [];

        foreach ($this->filesystem->list($path) as $status) {
            if ($status->isFile() && $status->path->extension() === 'sql') {
                $files[] = $status->path;
            }
        }

        return $files;
    }
}
