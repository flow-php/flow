<?php

declare(strict_types=1);

namespace Flow\Filesystem\Tests\Integration;

use Flow\Filesystem\Exception\FileChangedException;
use Flow\Filesystem\Exception\FileExistsException;
use Flow\Filesystem\Exception\RuntimeException;
use Flow\Filesystem\Local\NativeLocalFilesystem;
use Flow\Filesystem\Stream\NativeLocalDestinationStream;
use Flow\Filesystem\Tests\Double\ReplacingOnLockStreamWrapper;
use ReflectionProperty;

use function file_get_contents;
use function Flow\Filesystem\DSL\path;
use function fopen;
use function getmypid;
use function hash;
use function scandir;
use function stream_wrapper_restore;
use function unlink;

final class NativeLocalDestinationStreamTest extends NativeLocalFilesystemTestCase
{
    protected function tearDown(): void
    {
        @stream_wrapper_restore('file');

        parent::tearDown();
    }

    public function test_closing_empty_stream(): void
    {
        $fs = new NativeLocalFilesystem();
        $stream = $fs->writeTo(path(__DIR__ . '/var/file.txt'));
        static::assertTrue($stream->isOpen());
        $stream->close();
        static::assertFalse($stream->isOpen());
    }

    public function test_exclusive_stream_links_the_temporary_file_at_close(): void
    {
        $stream = NativeLocalDestinationStream::openExclusive(
            path(__DIR__ . '/var/exclusive.txt'),
            path(__DIR__ . '/var/.tmp.exclusive.txt'),
        );
        $stream->append('whole');

        static::assertSame(__DIR__ . '/var/exclusive.txt', $stream->path()->path());
        static::assertFileDoesNotExist(__DIR__ . '/var/exclusive.txt');

        $stream->close();
        $stream->close();

        static::assertSame('whole', file_get_contents(__DIR__ . '/var/exclusive.txt'));
        static::assertFileDoesNotExist(__DIR__ . '/var/.tmp.exclusive.txt');
    }

    public function test_exclusive_stream_refuses_an_existing_target_and_removes_the_temporary_file(): void
    {
        new NativeLocalFilesystem()
            ->writeTo(path(__DIR__ . '/var/exclusive.txt'))
            ->append('first')
            ->close();
        $stream = NativeLocalDestinationStream::openExclusive(
            path(__DIR__ . '/var/exclusive.txt'),
            path(__DIR__ . '/var/.tmp.exclusive.txt'),
        );
        $stream->append('second');

        try {
            $stream->close();
            static::fail('Expected the existing target to be refused');
        } catch (FileExistsException) {
        }

        $stream->close();

        static::assertSame('first', file_get_contents(__DIR__ . '/var/exclusive.txt'));
        static::assertFileDoesNotExist(__DIR__ . '/var/.tmp.exclusive.txt');
    }

    public function test_exclusive_stream_without_a_target_directory_fails_and_removes_the_temporary_file(): void
    {
        $stream = NativeLocalDestinationStream::openExclusive(
            path(__DIR__ . '/var/missing/exclusive.txt'),
            path(__DIR__ . '/var/.tmp.exclusive.txt'),
        );

        try {
            $stream->close();
            static::fail('Expected the link into a missing directory to fail');
        } catch (RuntimeException $e) {
            static::assertStringContainsString('was not created', $e->getMessage());
        }

        static::assertFileDoesNotExist(__DIR__ . '/var/.tmp.exclusive.txt');
    }

    public function test_writing_content_from_resource(): void
    {
        $fs = new NativeLocalFilesystem();

        $resource = fopen(__DIR__ . '/Fixtures/orders.csv', 'rb');
        static::assertIsResource($resource);

        $stream = $fs->writeTo(path(__DIR__ . '/var/orders.csv'));
        $stream->fromResource($resource);
        $stream->close();

        $status = $fs->status(path(__DIR__ . '/var/orders.csv'));
        static::assertNotNull($status);
        static::assertTrue($status->isFile());
        static::assertFalse($status->isDirectory());
        static::assertSame(
            file_get_contents(__DIR__ . '/Fixtures/orders.csv'),
            $fs->readFrom(path(__DIR__ . '/var/orders.csv'))->content(),
        );

        $fs->rm(path(__DIR__ . '/var/orders.csv'));
    }

    public function test_writing_contente(): void
    {
        $fs = new NativeLocalFilesystem();

        $stream = $fs->writeTo(path(__DIR__ . '/var/file.txt'));
        $stream->append('Hello, World!');
        $stream->close();

        $status = $fs->status(path(__DIR__ . '/var/file.txt'));
        static::assertNotNull($status);
        static::assertTrue($status->isFile());
        static::assertFalse($status->isDirectory());
        static::assertSame('Hello, World!', $fs->readFrom(path(__DIR__ . '/var/file.txt'))->content());

        $fs->rm(path(__DIR__ . '/var/file.txt'));
    }

    public function test_replacing_stream_is_refused_on_windows(): void
    {
        try {
            NativeLocalDestinationStream::openReplacing(
                path(__DIR__ . '/var/file.txt'),
                path(__DIR__ . '/var/.tmp.file.txt'),
                hash('xxh128', 'first'),
                'Windows',
            );
            static::fail('Expected Windows to be refused');
        } catch (RuntimeException $e) {
            static::assertSame(
                'replace() is not supported on Windows, the local filesystem cannot guarantee it there',
                $e->getMessage(),
            );
        }

        static::assertFileDoesNotExist(__DIR__ . '/var/.tmp.file.txt');
    }

    public function test_replacing_stream_opens_again_when_the_target_is_replaced_before_the_lock(): void
    {
        $this->givenFileExists(__DIR__ . '/var/file.txt', 'first');
        $this->givenFileExists(__DIR__ . '/var/newer.txt', 'newer');
        $stream = NativeLocalDestinationStream::openReplacing(
            path(__DIR__ . '/var/file.txt'),
            path(__DIR__ . '/var/.tmp.file.txt'),
            hash('xxh128', 'first'),
        );
        $stream->append('mine');
        ReplacingOnLockStreamWrapper::install(__DIR__ . '/var/newer.txt');

        try {
            $stream->close();
            static::fail('Expected the newer file to be refused');
        } catch (FileChangedException) {
        } finally {
            stream_wrapper_restore('file');
        }

        static::assertSame('newer', file_get_contents(__DIR__ . '/var/file.txt'));
        static::assertFileDoesNotExist(__DIR__ . '/var/.tmp.file.txt');
    }

    public function test_replacing_stream_reports_a_failed_lock_and_removes_the_temporary_file(): void
    {
        $this->givenFileExists(__DIR__ . '/var/file.txt', 'first');
        $stream = NativeLocalDestinationStream::openReplacing(
            path(__DIR__ . '/var/file.txt'),
            path(__DIR__ . '/var/.tmp.file.txt'),
            hash('xxh128', 'first'),
        );
        $stream->append('mine');
        ReplacingOnLockStreamWrapper::installWithFailingLocks();

        try {
            $stream->close();
            static::fail('Expected the lock to fail');
        } catch (RuntimeException $e) {
            static::assertStringStartsWith('flock() failed on ', $e->getMessage());
        } finally {
            stream_wrapper_restore('file');
        }

        static::assertSame('first', file_get_contents(__DIR__ . '/var/file.txt'));
        static::assertFileDoesNotExist(__DIR__ . '/var/.tmp.file.txt');
    }

    public function test_replacing_stream_reports_a_failed_rename_and_removes_the_temporary_file(): void
    {
        $this->givenFileExists(__DIR__ . '/var/file.txt', 'first');
        $stream = NativeLocalDestinationStream::openReplacing(
            path(__DIR__ . '/var/file.txt'),
            path(__DIR__ . '/var/.tmp.file.txt'),
            hash('xxh128', 'first'),
        );
        $stream->append('mine');
        ReplacingOnLockStreamWrapper::install();

        try {
            $stream->close();
            static::fail('Expected the rename to fail');
        } catch (RuntimeException $e) {
            static::assertStringEndsWith('file.txt was not replaced', $e->getMessage());
        } finally {
            stream_wrapper_restore('file');
        }

        static::assertSame('first', file_get_contents(__DIR__ . '/var/file.txt'));
        static::assertFileDoesNotExist(__DIR__ . '/var/.tmp.file.txt');
    }

    public function test_an_abandoned_create_leaves_nothing(): void
    {
        $this->givenFileExists(__DIR__ . '/var/abandoned/other.txt', 'other');
        $stream = new NativeLocalFilesystem()->create(path(__DIR__ . '/var/abandoned/file.txt'));
        $stream->append('mine');

        static::assertCount(4, (array) scandir(__DIR__ . '/var/abandoned'));

        unset($stream);

        static::assertSame(['.', '..', 'other.txt'], scandir(__DIR__ . '/var/abandoned'));
    }

    public function test_an_abandoned_replace_keeps_the_old_bytes_and_leaves_no_temporary_file(): void
    {
        $file = __DIR__ . '/var/abandoned/file.txt';
        $this->givenFileExists($file, 'first');
        $stream = new NativeLocalFilesystem()->replace(path($file), hash('xxh128', 'first'));
        $stream->append('mine');

        unset($stream);

        static::assertSame('first', file_get_contents($file));
        static::assertSame(['.', '..', 'file.txt'], scandir(__DIR__ . '/var/abandoned'));
    }

    public function test_a_closed_stream_changes_nothing_when_it_is_destroyed(): void
    {
        $file = __DIR__ . '/var/abandoned/file.txt';
        $this->givenFileExists($file, 'first');
        $closed = new NativeLocalFilesystem()->replace(path($file), hash('xxh128', 'first'));
        $closed->append('second')->close();
        $refused = new NativeLocalFilesystem()->replace(path($file), hash('xxh128', 'first'));

        try {
            $refused->append('third')->close();
            static::fail('Expected the stale version to be refused');
        } catch (FileChangedException) {
        }

        unset($closed, $refused);

        static::assertSame('second', file_get_contents($file));
        static::assertSame(['.', '..', 'file.txt'], scandir(__DIR__ . '/var/abandoned'));
    }

    public function test_an_abandoned_write_and_append_keep_their_bytes(): void
    {
        $file = __DIR__ . '/var/file.txt';
        $stream = new NativeLocalFilesystem()->writeTo(path($file));
        $stream->append('first');
        unset($stream);

        static::assertSame('first', file_get_contents($file));

        $stream = new NativeLocalFilesystem()->appendTo(path($file));
        $stream->append(' second');
        unset($stream);

        static::assertSame('first second', file_get_contents($file));
    }

    public function test_a_stream_destroyed_in_another_process_keeps_the_temporary_file(): void
    {
        $temporary = __DIR__ . '/var/.tmp.file.txt';
        $stream = NativeLocalDestinationStream::openExclusive(path(__DIR__ . '/var/file.txt'), path($temporary));
        new ReflectionProperty($stream, 'pid')->setValue($stream, (int) getmypid() + 1);

        unset($stream);

        static::assertFileExists($temporary);

        unlink($temporary);
    }
}
