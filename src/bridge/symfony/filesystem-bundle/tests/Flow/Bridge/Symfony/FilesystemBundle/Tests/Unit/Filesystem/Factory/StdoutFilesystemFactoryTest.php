<?php

declare(strict_types=1);

namespace Flow\Bridge\Symfony\FilesystemBundle\Tests\Unit\Filesystem\Factory;

use Flow\Bridge\Symfony\FilesystemBundle\Exception\InvalidArgumentException;
use Flow\Bridge\Symfony\FilesystemBundle\Filesystem\Factory\StdoutFilesystemFactory;
use PHPUnit\Framework\TestCase;

final class StdoutFilesystemFactoryTest extends TestCase
{
    public function test_creates_filesystem_with_given_mount_protocol(): void
    {
        static::assertSame('stdout', new StdoutFilesystemFactory()->create('stdout', [])->mount()->protocol);
    }

    public function test_throws_on_unknown_options(): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessageIsOrContains(
            'Filesystem factory for type "stdout" does not accept any options. Unknown keys: [foo, bar].',
        );

        new StdoutFilesystemFactory()->create('stdout', ['foo' => 1, 'bar' => 2]);
    }

    public function test_type_returns_stdout(): void
    {
        static::assertSame('stdout', new StdoutFilesystemFactory()->type());
    }
}
