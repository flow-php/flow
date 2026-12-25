<?php

declare(strict_types=1);

namespace Flow\ClickHouse\Tests\Context;

use Flow\Filesystem\Local\NativeLocalFilesystem;

use function bin2hex;
use function Flow\Filesystem\DSL\path_real;
use function mkdir;
use function random_bytes;

final readonly class TemporaryDirectory
{
    public string $path;

    public function __construct()
    {
        $this->path = path_real(
            new NativeLocalFilesystem()->getSystemTmpDir()->path() . '/flow_clickhouse_migrations_test_'
                . bin2hex(random_bytes(8)),
        )->path();
        mkdir($this->path, 0755, true);
    }

    public function cleanUp(): void
    {
        new NativeLocalFilesystem()->rm(path_real($this->path));
    }
}
