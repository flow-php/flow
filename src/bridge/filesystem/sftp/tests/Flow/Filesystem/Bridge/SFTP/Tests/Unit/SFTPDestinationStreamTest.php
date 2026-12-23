<?php

declare(strict_types=1);

namespace Flow\Filesystem\Bridge\SFTP\Tests\Unit;

use Flow\ETL\Tests\FlowTestCase;
use Flow\Filesystem\Bridge\SFTP\SFTPDestinationStream;
use Flow\Filesystem\Bridge\SFTP\SFTPDestinationStream\WriteMode;
use Flow\Filesystem\Exception\RuntimeException;
use Flow\Filesystem\Stream\Blocks;
use phpseclib4\Net\SFTP;

use function Flow\Filesystem\DSL\path;
use function unlink;

final class SFTPDestinationStreamTest extends FlowTestCase
{
    public function test_version_is_refused(): void
    {
        $blocks = new Blocks(1024);
        unlink($blocks->block()->path()->path());

        $this->expectException(RuntimeException::class);
        $this->expectExceptionMessageIsOrContains(
            'sftp://orders.csv has no version, its filesystem does not support replace()',
        );

        new SFTPDestinationStream(
            path('sftp:///orders.csv'),
            $blocks,
            new SFTP('localhost'),
            WriteMode::BLANK,
        )->version();
    }
}
