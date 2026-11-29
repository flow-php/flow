<?php

declare(strict_types=1);

namespace Flow\ETL\Tests\Mother;

use Flow\ETL\Storage\FilesystemRowsStorage;
use Flow\ETL\Values\Column\PhpBackend;
use Flow\Filesystem\Filesystem;

use function Flow\Filesystem\DSL\memory_filesystem;
use function Flow\Filesystem\DSL\path;

final class FilesystemRowsStorageMother
{
    public static function inMemory(): FilesystemRowsStorage
    {
        return self::on(memory_filesystem());
    }

    /**
     * @param int<1, max> $batchSize
     */
    public static function inMemoryWithBatchSize(int $batchSize): FilesystemRowsStorage
    {
        return self::onWithBatchSize(memory_filesystem(), $batchSize);
    }

    public static function on(Filesystem $filesystem): FilesystemRowsStorage
    {
        return new FilesystemRowsStorage($filesystem, path('memory://cache'), new PhpBackend());
    }

    /**
     * @param int<1, max> $batchSize
     */
    public static function onWithBatchSize(Filesystem $filesystem, int $batchSize): FilesystemRowsStorage
    {
        return new FilesystemRowsStorage($filesystem, path('memory://cache'), new PhpBackend(), $batchSize);
    }
}
