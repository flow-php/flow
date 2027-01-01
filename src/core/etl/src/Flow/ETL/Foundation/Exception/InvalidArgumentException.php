<?php

declare(strict_types=1);

namespace Flow\ETL\Foundation\Exception;

use Flow\Filesystem\Filesystem;
use Flow\Filesystem\Path;

use function array_map;
use function array_unique;
use function array_values;
use function implode;
use function sprintf;

class InvalidArgumentException extends Exception
{
    public static function because(string $format, float|int|string ...$parameters): self
    {
        return new self(sprintf($format, ...array_values($parameters)));
    }

    /**
     * @param non-empty-string $dsl the function or method the caller passes the paths to
     */
    public static function emptyPathList(string $dsl): self
    {
        return new self(sprintf('%s() needs at least one path. Pass a path, a glob, or a non-empty list.', $dsl));
    }

    /**
     * @param non-empty-string $dsl the function or method the caller passes the paths to
     * @param list<Path> $paths
     */
    public static function mixedProtocols(string $dsl, array $paths): self
    {
        return new self(sprintf(
            '%1$s() reads one protocol per list, the list has %2$s. Read each protocol with its own %1$s() and '
            . 'combine them with from_all().',
            $dsl,
            implode(
                ' and ',
                array_unique(array_map(static fn(Path $path): string => $path->protocol() . '://', $paths)),
            ),
        ));
    }

    /**
     * @param non-empty-string $dsl the function or method the caller passes the filesystem to
     */
    public static function unsupportedPath(Filesystem $filesystem, Path $path, string $dsl): self
    {
        return new self(sprintf(
            'Filesystem %s serves "%s://" paths, given: "%s". Pass the filesystem that handles this scheme, e.g. '
            . '%s($path, filesystem: aws_s3_filesystem(...)).',
            $filesystem::class,
            $filesystem->mount()->protocol,
            $path->uri(),
            $dsl,
        ));
    }
}
