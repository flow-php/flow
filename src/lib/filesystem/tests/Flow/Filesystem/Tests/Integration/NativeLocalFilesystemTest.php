<?php

declare(strict_types=1);

namespace Flow\Filesystem\Tests\Integration;

use Closure;
use ErrorException;
use Flow\Filesystem\Exception\FileChangedException;
use Flow\Filesystem\Exception\FileExistsException;
use Flow\Filesystem\Exception\InvalidArgumentException;
use Flow\Filesystem\Exception\InvalidSchemeException;
use Flow\Filesystem\Exception\RuntimeException;
use Flow\Filesystem\FileStatus;
use Flow\Filesystem\Local\NativeLocalFilesystem;
use Flow\Filesystem\Local\Permissions;
use Flow\Filesystem\Mount;
use Flow\Filesystem\Path\Filter\KeepAll;
use Flow\Filesystem\Stream\NativeLocalDestinationStream;
use Generator;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\Attributes\TestWith;

use function array_map;
use function bin2hex;
use function chmod;
use function error_reporting;
use function fclose;
use function file_exists;
use function file_get_contents;
use function fileperms;
use function flock;
use function Flow\Filesystem\DSL\native_local_filesystem;
use function Flow\Filesystem\DSL\path;
use function Flow\Filesystem\DSL\path_real;
use function fopen;
use function hash;
use function is_dir;
use function is_link;
use function iterator_to_array;
use function mb_substr;
use function mkdir;
use function random_bytes;
use function rename;
use function restore_error_handler;
use function scandir;
use function set_error_handler;
use function symlink;
use function sys_get_temp_dir;

final class NativeLocalFilesystemTest extends NativeLocalFilesystemTestCase
{
    /**
     * @return Generator<string, array{Closure(string): mixed, null|string}>
     */
    public static function changes_between_read_and_close(): Generator
    {
        yield 'writeTo() with the same length' => [
            static fn(string $file): mixed => native_local_filesystem()->writeTo(path($file))->append('other')->close(),
            'other',
        ];
        yield 'appendTo()' => [
            static fn(string $file): mixed => native_local_filesystem()->appendTo(path($file))->append('!')->close(),
            'first!',
        ];
        yield 'replace()' => [
            static fn(string $file): mixed => native_local_filesystem()
                ->replace(path($file), hash('xxh128', 'first'))
                ->append('winner')
                ->close(),
            'winner',
        ];
        yield 'rm()' => [static fn(string $file): mixed => native_local_filesystem()->rm(path($file)), null];
        yield 'rename() over the file' => [
            static function (string $file): void {
                native_local_filesystem()
                    ->writeTo(path($file . '.new'))
                    ->append('moved')
                    ->close();
                rename($file . '.new', $file);
            },
            'moved',
        ];
    }

    protected function setUp(): void
    {
        if (!file_exists(__DIR__ . '/var')) {
            mkdir(__DIR__ . '/var');
        }

        parent::setUp();
    }

    public function test_reading_a_missing_file_creates_no_directory(): void
    {
        $path = path(__DIR__ . '/var/absent/dir/file.txt');

        try {
            native_local_filesystem()->readFrom($path);
            static::fail('a missing file cannot be opened for reading');
        } catch (RuntimeException $e) {
            static::assertStringStartsWith('Cannot open file: ', $e->getMessage());
        }

        static::assertFalse(is_dir(__DIR__ . '/var/absent'));
    }

    public function test_append_to_rejects_mismatched_scheme(): void
    {
        $this->expectException(InvalidSchemeException::class);
        $this->expectExceptionMessageIsOrContains(
            'Scheme "memory://" is not supported by this protocol. Expected scheme is "file://"',
        );

        native_local_filesystem()->appendTo(path('memory:///var/foo.txt'));
    }

    public function test_appending_to_existing_blob(): void
    {
        $fs = native_local_filesystem();

        $stream = $fs->writeTo(path(__DIR__ . '/var/file.txt'));
        $stream->append("This is first line\n");
        $stream->close();

        $stream = $fs->appendTo(path(__DIR__ . '/var/file.txt'));
        $stream->append("This is second line\n");
        $stream->close();

        $status = $fs->status(path(__DIR__ . '/var/file.txt'));
        static::assertNotNull($status);
        static::assertTrue($status->isFile());
        static::assertFalse($status->isDirectory());
        static::assertSame(<<<'TXT'
            This is first line
            This is second line

            TXT, $fs->readFrom(path(__DIR__ . '/var/file.txt'))->content());

        $fs->rm(path(__DIR__ . '/var/file.txt'));
    }

    public function test_dir_exists(): void
    {
        $status = native_local_filesystem()->status(path(__DIR__));
        static::assertNotNull($status);
        static::assertFalse($status->isFile());
        static::assertTrue($status->isDirectory());
        static::assertNull(native_local_filesystem()->status(path(__DIR__ . '/not_existing_directory')));
    }

    public function test_fie_exists(): void
    {
        $status = native_local_filesystem()->status(path(__FILE__));
        static::assertNotNull($status);
        static::assertTrue($status->isFile());
        static::assertFalse($status->isDirectory());
        static::assertNull(native_local_filesystem()->status(path(__DIR__ . '/not_existing_file.php')));
    }

    public function test_file_pattern_exists(): void
    {
        $status = native_local_filesystem()->status(path(__DIR__ . '/**/*.txt'));
        static::assertNotNull($status);
        static::assertTrue($status->isFile());
        static::assertNull(native_local_filesystem()->status(path(__DIR__ . '/**/*.pdf')));
    }

    public function test_file_status_on_existing_file(): void
    {
        $fs = native_local_filesystem();

        $resource = fopen(__DIR__ . '/Fixtures/orders.csv', 'rb');
        static::assertIsResource($resource);
        $fs->writeTo(path(__DIR__ . '/var/file.txt'))->fromResource($resource);

        $status = $fs->status(path(__DIR__ . '/var/file.txt'));
        static::assertNotNull($status);
        static::assertTrue($status->isFile());
    }

    public function test_file_status_on_existing_folder(): void
    {
        $fs = native_local_filesystem();

        $resource = fopen(__DIR__ . '/Fixtures/orders.csv', 'rb');
        static::assertIsResource($resource);
        $fs->writeTo(path(__DIR__ . '/var/nested/orders/orders.txt'))->fromResource($resource);

        $status1 = $fs->status(path(__DIR__ . '/var/nested/orders'));
        static::assertNotNull($status1);
        static::assertTrue($status1->isDirectory());

        $status2 = $fs->status(path(__DIR__ . '/var/nested/orders/'));
        static::assertNotNull($status2);
        static::assertTrue($status2->isDirectory());
    }

    public function test_file_status_on_non_existing_file(): void
    {
        $fs = native_local_filesystem();

        static::assertNull($fs->status(path(__DIR__ . '/var/non-existing-file.txt')));
    }

    public function test_file_status_on_non_existing_folder(): void
    {
        $fs = native_local_filesystem();

        static::assertNull($fs->status(path(__DIR__ . '/var/non-existing-folder/')));
    }

    public function test_file_status_on_non_existing_pattern(): void
    {
        $fs = native_local_filesystem();

        static::assertNull($fs->status(path(__DIR__ . '/var/non-existing-folder/*')));
    }

    public function test_file_status_on_partial_path(): void
    {
        $fs = native_local_filesystem();

        $resource = fopen(__DIR__ . '/Fixtures/orders.csv', 'rb');
        static::assertIsResource($resource);
        $fs->writeTo(path(__DIR__ . '/var/some_path_to/file.txt'))->fromResource($resource);

        static::assertNull($fs->status(path(__DIR__ . '/var/some_path')));
    }

    public function test_file_status_on_root_folder(): void
    {
        $fs = native_local_filesystem();

        $status = $fs->status(path(__DIR__ . '/var/'));
        static::assertNotNull($status);
        static::assertTrue($status->isDirectory());
    }

    public function test_list_files_matching_partition_placeholder_pattern(): void
    {
        $fs = native_local_filesystem();

        $fs->writeTo(path(__DIR__ . '/var/placeholders/order-year=2024/123456-PL.csv'))->append('data');
        $fs->writeTo(path(__DIR__ . '/var/placeholders/order-year=2024/789-DE.csv'))->append('data');
        $fs->writeTo(path(__DIR__ . '/var/placeholders/order-year=2024/ignored.txt'))->append('data');

        $files = iterator_to_array($fs->list(path(__DIR__ . '/var/placeholders/order-year=2024/{order-name}.csv')));

        static::assertSame(
            ['123456-PL.csv', '789-DE.csv'],
            array_map(static fn(FileStatus $status) => $status->path->basename(), $files),
        );
    }

    public function test_list_matches_are_sorted_by_path(): void
    {
        $fs = native_local_filesystem();
        $fs->rm(path(__DIR__ . '/var/list_order'));

        foreach (['c', 'a', 'b'] as $directory) {
            foreach (['file_02.txt', 'file_01.txt'] as $file) {
                $fs->writeTo(path(__DIR__ . '/var/list_order/' . $directory . '/' . $file))->append('data');
            }
        }

        $expected = [
            path(__DIR__ . '/var/list_order/a/file_01.txt')->uri(),
            path(__DIR__ . '/var/list_order/a/file_02.txt')->uri(),
            path(__DIR__ . '/var/list_order/b/file_01.txt')->uri(),
            path(__DIR__ . '/var/list_order/b/file_02.txt')->uri(),
            path(__DIR__ . '/var/list_order/c/file_01.txt')->uri(),
            path(__DIR__ . '/var/list_order/c/file_02.txt')->uri(),
        ];

        static::assertSame($expected, array_map(
            static fn(FileStatus $status): string => $status->path->uri(),
            iterator_to_array($fs->list(path(__DIR__ . '/var/list_order/*/*.txt'), new KeepAll())),
        ));
        static::assertSame($expected, array_map(
            static fn(FileStatus $status): string => $status->path->uri(),
            iterator_to_array($fs->list(path(__DIR__ . '/var/list_order/**/*.txt'), new KeepAll())),
        ));
    }

    public function test_list_pattern_yields_paths_with_the_mount_protocol(): void
    {
        $fs = native_local_filesystem('workspace');
        $fs->writeTo(path('workspace://' . __DIR__ . '/var/mount_list/a.txt'))->append('data');
        $fs->writeTo(path('workspace://' . __DIR__ . '/var/mount_list/b.txt'))->append('data');

        $listed = iterator_to_array($fs->list(path('workspace://' . __DIR__ . '/var/mount_list/*.txt')));

        static::assertSame(
            [
                path('workspace://' . __DIR__ . '/var/mount_list/a.txt')->uri(),
                path('workspace://' . __DIR__ . '/var/mount_list/b.txt')->uri(),
            ],
            array_map(static fn(FileStatus $status): string => $status->path->uri(), $listed),
        );

        foreach ($listed as $status) {
            static::assertTrue($fs->status($status->path)?->isFile());
        }
    }

    public function test_status_pattern_yields_a_path_with_the_mount_protocol(): void
    {
        $fs = native_local_filesystem('workspace');
        $fs->writeTo(path('workspace://' . __DIR__ . '/var/mount_status/a.txt'))->append('data');

        static::assertSame(
            path('workspace://' . __DIR__ . '/var/mount_status/a.txt')->uri(),
            $fs->status(path('workspace://' . __DIR__ . '/var/mount_status/*.txt'))?->path->uri(),
        );
    }

    public function test_list_rejects_mismatched_scheme(): void
    {
        $this->expectException(InvalidSchemeException::class);

        iterator_to_array(native_local_filesystem()->list(path('memory:///var/foo.txt')));
    }

    public function test_move_blob(): void
    {
        $fs = native_local_filesystem();

        $fs->writeTo(path(__DIR__ . '/var/file.txt'))->append('Hello, World!');

        $fs->mv(path(__DIR__ . '/var/file.txt'), path(__DIR__ . '/var/file_mv.txt'));

        static::assertNull($fs->status(path(__DIR__ . '/var/file.txt')));
        static::assertSame('Hello, World!', $fs->readFrom(path(__DIR__ . '/var/file_mv.txt'))->content());
    }

    public function test_create_applies_permissions_to_the_final_file(): void
    {
        $fs = native_local_filesystem(permissions: new Permissions(0o660, 0o770));

        $fs
            ->create(path(__DIR__ . '/var/create_permissions/file.txt'))
            ->append('a')
            ->close();

        static::assertSame(0o660, fileperms(__DIR__ . '/var/create_permissions/file.txt') & 0o777);
    }

    public function test_create_makes_bytes_visible_only_at_close(): void
    {
        $fs = native_local_filesystem();

        $stream = $fs->create(path(__DIR__ . '/var/create/file.txt'))->append('whole');

        static::assertNull($fs->status(path(__DIR__ . '/var/create/file.txt')));

        $stream->close();

        static::assertSame('whole', $fs->readFrom(path(__DIR__ . '/var/create/file.txt'))->content());
        static::assertCount(1, iterator_to_array($fs->list(path(__DIR__ . '/var/create/*'), new KeepAll())));
    }

    public function test_create_of_existing_path_throws_at_close_and_keeps_the_first_content(): void
    {
        $fs = native_local_filesystem();
        $fs
            ->create(path(__DIR__ . '/var/create/file.txt'))
            ->append('first')
            ->close();
        $second = $fs->create(path(__DIR__ . '/var/create/file.txt'))->append('second');

        try {
            $second->close();
            static::fail('Expected the second create to be refused');
        } catch (FileExistsException) {
        }

        static::assertSame('first', $fs->readFrom(path(__DIR__ . '/var/create/file.txt'))->content());
        static::assertCount(1, iterator_to_array($fs->list(path(__DIR__ . '/var/create/*'), new KeepAll())));
    }

    public function test_create_rejects_pattern_path(): void
    {
        $this->expectException(InvalidArgumentException::class);

        native_local_filesystem()->create(path(__DIR__ . '/var/*.txt'));
    }

    public function test_create_rejects_system_tmp_dir(): void
    {
        $this->expectException(RuntimeException::class);

        native_local_filesystem()->create(path(sys_get_temp_dir()));
    }

    public function test_mv_from_missing_source_returns_false_without_a_warning_or_a_new_directory(): void
    {
        set_error_handler(
            static fn(int $level, string $message): never => throw new ErrorException($message, 0, $level),
        );

        try {
            static::assertFalse(native_local_filesystem()->mv(
                path(__DIR__ . '/var/missing.txt'),
                path(__DIR__ . '/var/mv_missing/target.txt'),
            ));
        } finally {
            restore_error_handler();
        }

        static::assertNull(native_local_filesystem()->status(path(__DIR__ . '/var/mv_missing')));
    }

    public function test_write_to_a_directory_that_appears_before_mkdir_raises_no_warning(): void
    {
        $reporting = error_reporting(E_ALL);
        set_error_handler(static fn(int $level, string $message): bool => (error_reporting() & $level) === 0
            ? true
            : throw new ErrorException($message, 0, $level));

        try {
            native_local_filesystem()
                ->writeTo(path(__DIR__ . '/var/appears/../appears/file.txt'))
                ->append('content')
                ->close();
        } finally {
            restore_error_handler();
            error_reporting($reporting);
        }

        static::assertSame('content', file_get_contents(__DIR__ . '/var/appears/file.txt'));
    }

    public function test_write_to_a_directory_below_a_file_throws_without_a_warning(): void
    {
        $this->givenFileExists(__DIR__ . '/var/blocked', 'content');

        $reporting = error_reporting(E_ALL);
        set_error_handler(static fn(int $level, string $message): bool => (error_reporting() & $level) === 0
            ? true
            : throw new ErrorException($message, 0, $level));

        try {
            $this->expectException(RuntimeException::class);
            $this->expectExceptionMessageIsOrContains('was not created');

            native_local_filesystem()->writeTo(path(__DIR__ . '/var/blocked/dir/file.txt'));
        } finally {
            restore_error_handler();
            error_reporting($reporting);
        }
    }

    public function test_mv_moves_directory_over_existing_file(): void
    {
        $fs = native_local_filesystem();
        $fs
            ->writeTo(path(__DIR__ . '/var/mv_dir/a.txt'))
            ->append('a')
            ->close();
        $fs
            ->writeTo(path(__DIR__ . '/var/mv_target'))
            ->append('old')
            ->close();

        static::assertTrue($fs->mv(path(__DIR__ . '/var/mv_dir'), path(__DIR__ . '/var/mv_target')));
        static::assertSame('a', $fs->readFrom(path(__DIR__ . '/var/mv_target/a.txt'))->content());
    }

    public function test_mv_moves_file_over_existing_directory(): void
    {
        $fs = native_local_filesystem();
        $fs
            ->writeTo(path(__DIR__ . '/var/mv_source.txt'))
            ->append('new')
            ->close();
        $fs
            ->writeTo(path(__DIR__ . '/var/mv_target/a.txt'))
            ->append('a')
            ->close();

        static::assertTrue($fs->mv(path(__DIR__ . '/var/mv_source.txt'), path(__DIR__ . '/var/mv_target')));
        static::assertSame('new', $fs->readFrom(path(__DIR__ . '/var/mv_target'))->content());
    }

    public function test_mv_replaces_existing_file(): void
    {
        $fs = native_local_filesystem();
        $fs
            ->writeTo(path(__DIR__ . '/var/mv_source.txt'))
            ->append('new')
            ->close();
        $fs
            ->writeTo(path(__DIR__ . '/var/mv_target.txt'))
            ->append('old')
            ->close();

        static::assertTrue($fs->mv(path(__DIR__ . '/var/mv_source.txt'), path(__DIR__ . '/var/mv_target.txt')));
        static::assertNull($fs->status(path(__DIR__ . '/var/mv_source.txt')));
        static::assertSame('new', $fs->readFrom(path(__DIR__ . '/var/mv_target.txt'))->content());
    }

    public function test_permissions_apply_to_appended_new_file(): void
    {
        $fs = native_local_filesystem(permissions: new Permissions(0o660, 0o770));
        $fs
            ->appendTo(path(__DIR__ . '/var/permissions_append.txt'))
            ->append('a')
            ->close();

        static::assertSame(0o660, fileperms(__DIR__ . '/var/permissions_append.txt') & 0o777);
    }

    public function test_permissions_apply_to_directory_created_by_mv(): void
    {
        $fs = native_local_filesystem(permissions: new Permissions(0o660, 0o770));
        native_local_filesystem()
            ->writeTo(path(__DIR__ . '/var/permissions_source.txt'))
            ->append('a')
            ->close();

        $fs->mv(path(__DIR__ . '/var/permissions_source.txt'), path(__DIR__ . '/var/permissions_mv/target.txt'));

        static::assertSame(0o770, fileperms(__DIR__ . '/var/permissions_mv') & 0o777);
    }

    public function test_permissions_apply_to_written_file_and_every_created_directory_only(): void
    {
        $existingMode = fileperms(__DIR__ . '/var') & 0o777;
        $fs = native_local_filesystem(permissions: new Permissions(0o660, 0o770));

        $fs
            ->writeTo(path(__DIR__ . '/var/permissions_write/nested/file.txt'))
            ->append('a')
            ->close();

        static::assertSame(0o660, fileperms(__DIR__ . '/var/permissions_write/nested/file.txt') & 0o777);
        static::assertSame(0o770, fileperms(__DIR__ . '/var/permissions_write/nested') & 0o777);
        static::assertSame(0o770, fileperms(__DIR__ . '/var/permissions_write') & 0o777);
        static::assertSame($existingMode, fileperms(__DIR__ . '/var') & 0o777);
    }

    public function test_mv_rejects_mismatched_destination_scheme(): void
    {
        $this->expectException(InvalidSchemeException::class);

        native_local_filesystem()->mv(path(__DIR__ . '/var/a.txt'), path('memory:///var/b.txt'));
    }

    public function test_mv_rejects_mismatched_source_scheme(): void
    {
        $this->expectException(InvalidSchemeException::class);

        native_local_filesystem()->mv(path('memory:///var/a.txt'), path(__DIR__ . '/var/b.txt'));
    }

    public function test_not_removing_a_content_when_its_not_a_full_folder_path_pattern(): void
    {
        $fs = native_local_filesystem();

        $resource1 = fopen(__DIR__ . '/Fixtures/orders.csv', 'rb');
        static::assertIsResource($resource1);
        $fs->writeTo(path(__DIR__ . '/var/nested/orders/orders.txt'))->fromResource($resource1);

        $resource2 = fopen(__DIR__ . '/Fixtures/orders.csv', 'rb');
        static::assertIsResource($resource2);
        $fs->writeTo(path(__DIR__ . '/var/nested/orders/orders.csv'))->fromResource($resource2);

        $resource3 = fopen(__DIR__ . '/Fixtures/orders.csv', 'rb');
        static::assertIsResource($resource3);
        $fs->writeTo(path(__DIR__ . '/var/nested/orders/orders_01.csv'))->fromResource($resource3);

        $status1 = $fs->status(path(__DIR__ . '/var/nested/orders/orders.csv'));
        static::assertNotNull($status1);
        static::assertTrue($status1->isFile());

        $status2 = $fs->status(path(__DIR__ . '/var/nested/orders/orders_01.csv'));
        static::assertNotNull($status2);
        static::assertTrue($status2->isFile());

        static::assertFalse($fs->rm(path(__DIR__ . '/var/nested/orders/ord')));
    }

    public function test_open_file_stream_for_existing_file(): void
    {
        $stream = native_local_filesystem()->readFrom(path(__FILE__));

        $fileContent = file_get_contents(__FILE__);
        static::assertIsString($fileContent);
        static::assertSame(mb_substr($fileContent, 0, 100), $stream->read(100, 0));
    }

    public function test_open_file_stream_for_non_existing_file(): void
    {
        $path = __DIR__ . '/var/file.txt';

        $stream = native_local_filesystem()->writeTo(path($path));

        static::assertInstanceOf(NativeLocalDestinationStream::class, $stream);
    }

    public function test_read_from_rejects_mismatched_scheme(): void
    {
        $this->expectException(InvalidSchemeException::class);

        native_local_filesystem()->readFrom(path('memory:///var/foo.txt'));
    }

    public function test_reading_partitioned_folder(): void
    {
        $statuses = iterator_to_array(native_local_filesystem()->list(
            path(__DIR__ . '/Fixtures/partitioned/**/*.txt'),
            new KeepAll(),
        ));

        $uris = array_map(static fn(FileStatus $s): string => $s->path->uri(), $statuses);
        static::assertSame(
            [
                path(__DIR__ . '/Fixtures/partitioned/partition_01=a/file_01.txt')->uri(),
                path(__DIR__ . '/Fixtures/partitioned/partition_01=b/file_02.txt')->uri(),
            ],
            $uris,
        );
    }

    public function test_reading_partitioned_folder_with_pattern(): void
    {
        $statuses = iterator_to_array(native_local_filesystem()->list(
            path(__DIR__ . '/Fixtures/partitioned/partition_01=*/*.txt'),
            new KeepAll(),
        ));

        $uris = array_map(static fn(FileStatus $s): string => $s->path->uri(), $statuses);
        static::assertSame(
            [
                path(__DIR__ . '/Fixtures/partitioned/partition_01=a/file_01.txt')->uri(),
                path(__DIR__ . '/Fixtures/partitioned/partition_01=b/file_02.txt')->uri(),
            ],
            $uris,
        );
    }

    public function test_remove_directory_with_content_when_exists(): void
    {
        $fs = native_local_filesystem();

        $dirPath = path_real(__DIR__ . '/var/flow-fs-test-directory/');

        $stream = $fs->writeTo(path_real($dirPath->path() . '/remove_file_when_exists.txt'));
        $stream->append('some data to make file not empty');
        $stream->close();

        $dirStatus = $fs->status($dirPath);
        static::assertNotNull($dirStatus);
        static::assertTrue($dirStatus->isDirectory());

        $fileStatus = $fs->status($stream->path());
        static::assertNotNull($fileStatus);
        static::assertTrue($fileStatus->isFile());
    }

    public function test_remove_file_when_exists(): void
    {
        $fs = native_local_filesystem();

        $stream = $fs->writeTo(path_real(__DIR__ . '/var/flow-fs-test/remove_file_when_exists.txt'));
        $stream->append('some data to make file not empty');
        $stream->close();

        $status = $fs->status($stream->path());
        static::assertNotNull($status);
        static::assertTrue($status->isFile());

        static::assertTrue($fs->rm($stream->path()));

        static::assertNull($fs->status($stream->path()));
    }

    public function test_remove_pattern(): void
    {
        $fs = native_local_filesystem();

        $dirPath = path_real(__DIR__ . '/var/flow-fs-test-directory/');

        $stream = $fs->writeTo(path_real($dirPath->path() . '/remove_file_when_exists.txt'));
        $stream->append('some data to make file not empty');
        $stream->close();

        $dirStatus = $fs->status($dirPath);
        static::assertNotNull($dirStatus);
        static::assertTrue($dirStatus->isDirectory());

        $fileStatus = $fs->status($stream->path());
        static::assertNotNull($fileStatus);
        static::assertTrue($fileStatus->isFile());

        $fs->rm(path_real($dirPath->path() . '/*.txt'));

        $dirStatusAfter = $fs->status($dirPath);
        static::assertNotNull($dirStatusAfter);
        static::assertTrue($dirStatusAfter->isDirectory());
        static::assertNull($fs->status($stream->path()));
        $fs->rm($dirPath);
    }

    public function test_removing_folder(): void
    {
        $fs = native_local_filesystem();

        $resource1 = fopen(__DIR__ . '/Fixtures/orders.csv', 'rb');
        static::assertIsResource($resource1);
        $fs->writeTo(path(__DIR__ . '/var/orders.csv'))->fromResource($resource1);

        $resource2 = fopen(__DIR__ . '/Fixtures/orders.csv', 'rb');
        static::assertIsResource($resource2);
        $fs->writeTo(path(__DIR__ . '/var/nested/orders/orders.csv'))->fromResource($resource2);

        $resource3 = fopen(__DIR__ . '/Fixtures/orders.csv', 'rb');
        static::assertIsResource($resource3);
        $fs->writeTo(path(__DIR__ . '/var/nested/orders/orders_01.csv'))->fromResource($resource3);

        $status1 = $fs->status(path(__DIR__ . '/var/nested/orders/orders.csv'));
        static::assertNotNull($status1);
        static::assertTrue($status1->isFile());

        $status2 = $fs->status(path(__DIR__ . '/var/nested/orders/orders_01.csv'));
        static::assertNotNull($status2);
        static::assertTrue($status2->isFile());

        $fs->rm(path(__DIR__ . '/var/nested/orders'));

        $status3 = $fs->status(path(__DIR__ . '/var/orders.csv'));
        static::assertNotNull($status3);
        static::assertTrue($status3->isFile());
        static::assertNull($fs->status(path(__DIR__ . '/var/nested/orders/orders.csv')));
        static::assertNull($fs->status(path(__DIR__ . '/var/nested/orders/orders_01.csv')));
    }

    public function test_removing_folder_pattern(): void
    {
        $fs = native_local_filesystem();

        $resource1 = fopen(__DIR__ . '/Fixtures/orders.csv', 'rb');
        static::assertIsResource($resource1);
        $fs->writeTo(path(__DIR__ . '/var/nested/orders/orders.txt'))->fromResource($resource1);

        $resource2 = fopen(__DIR__ . '/Fixtures/orders.csv', 'rb');
        static::assertIsResource($resource2);
        $fs->writeTo(path(__DIR__ . '/var/nested/orders/orders.csv'))->fromResource($resource2);

        $resource3 = fopen(__DIR__ . '/Fixtures/orders.csv', 'rb');
        static::assertIsResource($resource3);
        $fs->writeTo(path(__DIR__ . '/var/nested/orders/orders_01.csv'))->fromResource($resource3);

        $status1 = $fs->status(path(__DIR__ . '/var/nested/orders/orders.csv'));
        static::assertNotNull($status1);
        static::assertTrue($status1->isFile());

        $status2 = $fs->status(path(__DIR__ . '/var/nested/orders/orders_01.csv'));
        static::assertNotNull($status2);
        static::assertTrue($status2->isFile());

        $fs->rm(path(__DIR__ . '/var/nested/orders/*.csv'));

        $status3 = $fs->status(path(__DIR__ . '/var/nested/orders/orders.txt'));
        static::assertNotNull($status3);
        static::assertTrue($status3->isFile());
        static::assertNull($fs->status(path(__DIR__ . '/var/nested/orders/orders.csv')));
        static::assertNull($fs->status(path(__DIR__ . '/var/nested/orders/orders_01.csv')));
    }

    public function test_removing_pattern_with_redundant_slashes(): void
    {
        $fs = native_local_filesystem();

        $resource = fopen(__DIR__ . '/Fixtures/orders.csv', 'rb');
        static::assertIsResource($resource);
        $fs->writeTo(path(__DIR__ . '/var/redundant_slash/file.txt'))->fromResource($resource);

        $fs->rm(path(__DIR__ . '/var/redundant_slash//*.txt'));

        static::assertNull($fs->status(path(__DIR__ . '/var/redundant_slash/file.txt')));
    }

    public function test_removing_recursive_pattern_with_nested_directories(): void
    {
        $fs = native_local_filesystem();

        $resource1 = fopen(__DIR__ . '/Fixtures/orders.csv', 'rb');
        static::assertIsResource($resource1);
        $fs->writeTo(path(__DIR__ . '/var/recursive_rm/dir_a/file1.txt'))->fromResource($resource1);

        $resource2 = fopen(__DIR__ . '/Fixtures/orders.csv', 'rb');
        static::assertIsResource($resource2);
        $fs->writeTo(path(__DIR__ . '/var/recursive_rm/dir_a/nested/file2.txt'))->fromResource($resource2);

        $resource3 = fopen(__DIR__ . '/Fixtures/orders.csv', 'rb');
        static::assertIsResource($resource3);
        $fs->writeTo(path(__DIR__ . '/var/recursive_rm/dir_b/file3.txt'))->fromResource($resource3);

        $fs->rm(path(__DIR__ . '/var/recursive_rm/**/*'));

        static::assertNull($fs->status(path(__DIR__ . '/var/recursive_rm/dir_a/file1.txt')));
        static::assertNull($fs->status(path(__DIR__ . '/var/recursive_rm/dir_a/nested/file2.txt')));
        static::assertNull($fs->status(path(__DIR__ . '/var/recursive_rm/dir_b/file3.txt')));
    }

    public function test_rm_rejects_mismatched_scheme(): void
    {
        $this->expectException(InvalidSchemeException::class);

        native_local_filesystem()->rm(path('memory:///var/foo.txt'));
    }

    public function test_rm_without_recursion_refuses_non_empty_directory(): void
    {
        $fs = native_local_filesystem();
        $fs
            ->writeTo(path(__DIR__ . '/var/rm_non_recursive/file.txt'))
            ->append('data')
            ->close();

        try {
            $fs->rm(path(__DIR__ . '/var/rm_non_recursive'), false);
            static::fail('Expected a non-empty directory to be refused');
        } catch (RuntimeException $e) {
            static::assertStringContainsString('rm_non_recursive was not removed', $e->getMessage());
        }

        static::assertSame('data', $fs->readFrom(path(__DIR__ . '/var/rm_non_recursive/file.txt'))->content());
    }

    public function test_rm_without_recursion_refuses_pattern_matching_non_empty_directory(): void
    {
        $fs = native_local_filesystem();
        $fs
            ->writeTo(path(__DIR__ . '/var/rm_non_recursive_pattern/dir/file.txt'))
            ->append('data')
            ->close();

        $this->expectException(RuntimeException::class);

        $fs->rm(path(__DIR__ . '/var/rm_non_recursive_pattern/*'), false);
    }

    public function test_rm_without_recursion_removes_empty_directory(): void
    {
        $fs = native_local_filesystem();
        $fs
            ->writeTo(path(__DIR__ . '/var/rm_empty/file.txt'))
            ->append('data')
            ->close();
        $fs->rm(path(__DIR__ . '/var/rm_empty/file.txt'), false);

        static::assertTrue($fs->rm(path(__DIR__ . '/var/rm_empty'), false));
        static::assertNull($fs->status(path(__DIR__ . '/var/rm_empty')));
    }

    public function test_scan_yields_all_matching_files(): void
    {
        $statuses = iterator_to_array(native_local_filesystem()->list(path(__DIR__
        . '/Fixtures/multi_partitions/**/*.txt')));

        $uris = array_map(static fn(FileStatus $s): string => $s->path->uri(), $statuses);

        static::assertSame(
            [
                path(__DIR__ . '/Fixtures/multi_partitions/date=2022-01-01/country=de/file.txt')->uri(),
                path(__DIR__ . '/Fixtures/multi_partitions/date=2022-01-01/country=pl/file.txt')->uri(),
                path(__DIR__ . '/Fixtures/multi_partitions/date=2022-01-02/country=de/file.txt')->uri(),
                path(__DIR__ . '/Fixtures/multi_partitions/date=2022-01-02/country=pl/file.txt')->uri(),
                path(__DIR__ . '/Fixtures/multi_partitions/date=2022-01-03/country=de/file.txt')->uri(),
                path(__DIR__ . '/Fixtures/multi_partitions/date=2022-01-03/country=pl/file.txt')->uri(),
                path(__DIR__ . '/Fixtures/multi_partitions/date=2022-01-04/country=de/file.txt')->uri(),
                path(__DIR__ . '/Fixtures/multi_partitions/date=2022-01-04/country=pl/file.txt')->uri(),
                path(__DIR__ . '/Fixtures/multi_partitions/date=2022-01-05/country=de/file.txt')->uri(),
                path(__DIR__ . '/Fixtures/multi_partitions/date=2022-01-05/country=pl/file.txt')->uri(),
            ],
            $uris,
        );
    }

    public function test_status_rejects_mismatched_scheme(): void
    {
        $this->expectException(InvalidSchemeException::class);

        native_local_filesystem()->status(path('memory:///var/foo.txt'));
    }

    #[TestWith(['aws-s3://bucket/orders.csv'])]
    #[TestWith(['memory://orders.csv'])]
    #[TestWith(['stdout://orders.csv'])]
    public function test_local_filesystem_does_not_support_remote_paths(string $uri): void
    {
        static::assertFalse(native_local_filesystem()->supports(path($uri)));
    }

    #[TestWith(['/tmp/orders.csv'])]
    #[TestWith(['file:///tmp/orders.csv'])]
    #[TestWith(['orders.csv'])]
    #[TestWith(['./orders.csv'])]
    #[TestWith(['/tmp/date={date}/orders.csv'])]
    #[TestWith(['/tmp/**/*.csv'])]
    public function test_local_filesystem_supports_local_paths(string $uri): void
    {
        static::assertTrue(native_local_filesystem()->supports(path($uri)));
    }

    public function test_tmp_dir_status(): void
    {
        $fs = native_local_filesystem();

        $status = $fs->status($fs->getSystemTmpDir());
        static::assertNotNull($status);
        static::assertTrue($status->isDirectory());
    }

    public function test_write_to_rejects_mismatched_scheme(): void
    {
        $this->expectException(InvalidSchemeException::class);

        native_local_filesystem()->writeTo(path('memory:///var/foo.txt'));
    }

    public function test_write_to_tmp_dir(): void
    {
        $fs = native_local_filesystem();

        $stream = $fs->writeTo($fs->getSystemTmpDir()->suffix('file.txt'));
        $stream->append('Hello, World!');
        $stream->close();

        $status = $fs->status($fs->getSystemTmpDir()->suffix('file.txt'));
        static::assertNotNull($status);
        static::assertTrue($status->isFile());
        static::assertSame('Hello, World!', $fs->readFrom($fs->getSystemTmpDir()->suffix('file.txt'))->content());

        $fs->rm($fs->getSystemTmpDir()->suffix('file.txt'));
    }

    public function test_write_to_tmp_dir_as_to_a_file(): void
    {
        $fs = native_local_filesystem();

        $this->expectExceptionMessageIsOrContains('Cannot write to system tmp directory');

        $fs->writeTo($fs->getSystemTmpDir());
    }

    public function test_writing_to_file(): void
    {
        $fs = native_local_filesystem();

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

    public function test_writing_to_file_from_resources(): void
    {
        $fs = native_local_filesystem();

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

    public function test_configuration_round_trips_the_protocol(): void
    {
        $filesystem = new NativeLocalFilesystem(new Mount('local'));

        static::assertSame(['protocol' => 'local', 'permissions' => null], $filesystem->normalize());
        static::assertEquals($filesystem, NativeLocalFilesystem::fromArray($filesystem->normalize()));
    }

    public function test_configuration_round_trips_the_permissions(): void
    {
        $filesystem = native_local_filesystem(permissions: Permissions::private());

        static::assertSame(
            ['protocol' => 'file', 'permissions' => ['file' => 0o600, 'directory' => 0o700]],
            $filesystem->normalize(),
        );
        static::assertEquals($filesystem, NativeLocalFilesystem::fromArray($filesystem->normalize()));
    }

    #[TestWith([['protocol' => 'file']])]
    #[TestWith([['protocol' => 'file', 'permissions' => 'private']])]
    #[TestWith([['protocol' => 'file', 'permissions' => ['file' => 0o600]]])]
    public function test_a_configuration_with_invalid_permissions_is_refused(array $configuration): void
    {
        $this->expectException(InvalidArgumentException::class);

        NativeLocalFilesystem::fromArray($configuration);
    }

    public function test_a_configuration_without_a_protocol_is_refused(): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessageIsOrContains('NativeLocalFilesystem configuration must hold a "protocol" string');

        NativeLocalFilesystem::fromArray([]);
    }

    public function test_mv_creates_the_target_parent_directory(): void
    {
        $fs = native_local_filesystem();
        $root = path(sys_get_temp_dir() . '/flow-mv-' . bin2hex(random_bytes(4)));
        $fs->writeTo($root->suffix('/a.txt'))->append('moved')->close();

        static::assertTrue($fs->mv($root->suffix('/a.txt'), $root->suffix('/dept=x/deeper/a.txt')));
        static::assertSame('moved', $fs->readFrom($root->suffix('/dept=x/deeper/a.txt'))->content());

        $fs->rm($root);
    }

    public function test_replace_writes_over_the_version_that_was_read(): void
    {
        $fs = native_local_filesystem();
        $file = __DIR__ . '/var/replace/file.txt';
        $this->givenFileExists($file, 'first');
        $source = $fs->readFrom(path($file));
        $stream = $fs->replace(path($file), $source->version())->append($source->content() . ' second');
        $source->close();

        static::assertSame('first', file_get_contents($file));

        $stream->close();
        $stream->close();

        static::assertSame('first second', file_get_contents($file));
        static::assertSame(hash('xxh128', 'first second'), $stream->version());
        static::assertSame(['.', '..', 'file.txt'], scandir(__DIR__ . '/var/replace'));
    }

    public function test_chained_replace_uses_the_version_of_the_previous_one(): void
    {
        $fs = native_local_filesystem();
        $file = __DIR__ . '/var/replace/file.txt';
        $this->givenFileExists($file, 'first');
        $second = $fs->replace(path($file), hash('xxh128', 'first'))->append('second');
        $second->close();

        $fs->replace(path($file), $second->version())->append('third')->close();

        static::assertSame('third', file_get_contents($file));
    }

    public function test_replace_after_create_uses_the_version_from_a_read(): void
    {
        $fs = native_local_filesystem();
        $file = __DIR__ . '/var/replace/file.txt';
        $created = $fs->create(path($file))->append('first');
        $created->close();

        $fs
            ->replace(path($file), $fs->readFrom(path($file))->version())
            ->append('second')
            ->close();

        static::assertSame('second', file_get_contents($file));

        $this->expectException(RuntimeException::class);
        $this->expectExceptionMessageIsOrContains('only replace() knows the version that it wrote');

        $created->version();
    }

    /**
     * @param Closure(string): mixed $change
     */
    #[DataProvider('changes_between_read_and_close')]
    public function test_replace_refuses_a_file_changed_between_read_and_close(Closure $change, ?string $kept): void
    {
        $file = __DIR__ . '/var/replace/file.txt';
        $this->givenFileExists($file, 'first');
        $stream = native_local_filesystem()->replace(path($file), hash('xxh128', 'first'))->append('mine');
        $change($file);

        try {
            $stream->close();
            static::fail('Expected the changed file to be refused');
        } catch (FileChangedException $e) {
            static::assertStringStartsWith('File changed since it was read: ', $e->getMessage());
        }

        $stream->close();

        static::assertSame($kept, file_exists($file) ? file_get_contents($file) : null);
        static::assertSame($kept === null ? ['.', '..'] : ['.', '..', 'file.txt'], scandir(__DIR__ . '/var/replace'));

        $this->expectException(RuntimeException::class);
        $this->expectExceptionMessageIsOrContains('only replace() knows the version that it wrote');

        $stream->version();
    }

    public function test_replace_refuses_a_file_that_another_handle_locks_and_succeeds_after_its_release(): void
    {
        $fs = native_local_filesystem();
        $file = __DIR__ . '/var/replace/file.txt';
        $this->givenFileExists($file, 'first');
        $stream = $fs->replace(path($file), hash('xxh128', 'first'))->append('mine');
        $holder = fopen($file, 'r+b');
        static::assertIsResource($holder);
        static::assertTrue(flock($holder, LOCK_EX));

        try {
            $stream->close();
            static::fail('Expected the locked file to be refused');
        } catch (FileChangedException) {
        } finally {
            fclose($holder);
        }

        static::assertSame('first', file_get_contents($file));
        static::assertSame(['.', '..', 'file.txt'], scandir(__DIR__ . '/var/replace'));

        $fs->replace(path($file), hash('xxh128', 'first'))->append('second')->close();

        static::assertSame('second', file_get_contents($file));
    }

    public function test_replace_of_a_directory_fails_and_leaves_no_temporary_file(): void
    {
        $this->givenFileExists(__DIR__ . '/var/replace/directory/file.txt', 'first');
        $stream = native_local_filesystem()->replace(path(__DIR__ . '/var/replace/directory'), 'version');

        try {
            $stream->close();
            static::fail('Expected the directory to be refused');
        } catch (RuntimeException $e) {
            static::assertStringStartsWith('Cannot open file: ', $e->getMessage());
        }

        static::assertSame(['.', '..', 'directory'], scandir(__DIR__ . '/var/replace'));
    }

    public function test_replace_in_a_missing_directory_is_refused_at_the_call_and_creates_nothing(): void
    {
        try {
            native_local_filesystem()->replace(path(__DIR__ . '/var/replace_missing/file.txt'), 'version');
            static::fail('Expected the missing directory to be refused');
        } catch (FileChangedException $e) {
            static::assertStringStartsWith('File changed since it was read: ', $e->getMessage());
        }

        static::assertFileDoesNotExist(__DIR__ . '/var/replace_missing');
    }

    public function test_replace_refuses_the_same_paths_as_write_to(): void
    {
        $refused = [];

        foreach ([
            native_local_filesystem()->getSystemTmpDir(),
            path('memory://file.txt'),
            path(__DIR__ . '/var/*.txt'),
        ] as $path) {
            try {
                native_local_filesystem()->replace($path, 'version');
            } catch (RuntimeException|InvalidSchemeException|InvalidArgumentException $e) {
                $refused[] = $e::class;
            }
        }

        static::assertSame(
            [RuntimeException::class, InvalidSchemeException::class, InvalidArgumentException::class],
            $refused,
        );
    }

    public function test_replace_through_a_symlink_keeps_the_link(): void
    {
        $fs = native_local_filesystem();
        $file = __DIR__ . '/var/replace/file.txt';
        $link = __DIR__ . '/var/replace/link.txt';
        $this->givenFileExists($file, 'first');
        symlink($file, $link);

        $fs
            ->replace(path($link), $fs->readFrom(path($link))->version())
            ->append('second')
            ->close();

        static::assertTrue(is_link($link));
        static::assertFalse(is_link($file));
        static::assertSame('second', file_get_contents($file));
    }

    public function test_replace_keeps_the_mode_of_the_target(): void
    {
        $file = __DIR__ . '/var/replace/file.txt';
        $this->givenFileExists($file, 'first');
        chmod($file, 0o640);

        native_local_filesystem()->replace(path($file), hash('xxh128', 'first'))->append('second')->close();

        static::assertSame(0o640, fileperms($file) & 0o777);
    }

    public function test_replace_applies_configured_permissions_over_the_mode_of_the_target(): void
    {
        $file = __DIR__ . '/var/replace/file.txt';
        $this->givenFileExists($file, 'first');
        chmod($file, 0o640);

        native_local_filesystem(permissions: new Permissions(0o660, 0o770))
            ->replace(path($file), hash('xxh128', 'first'))
            ->append('second')
            ->close();

        static::assertSame(0o660, fileperms($file) & 0o777);
    }

    public function test_replace_version_before_close_is_refused(): void
    {
        $this->givenFileExists(__DIR__ . '/var/replace/file.txt', 'first');
        $stream = native_local_filesystem()->replace(path(__DIR__ . '/var/replace/file.txt'), hash('xxh128', 'first'));

        try {
            $stream->version();
            static::fail('Expected no version before close()');
        } catch (RuntimeException $e) {
            static::assertStringContainsString('only replace() knows the version that it wrote', $e->getMessage());
        } finally {
            $stream->close();
        }
    }
}
