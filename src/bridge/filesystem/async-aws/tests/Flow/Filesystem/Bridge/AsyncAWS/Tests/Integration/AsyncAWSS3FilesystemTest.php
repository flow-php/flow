<?php

declare(strict_types=1);

namespace Flow\Filesystem\Bridge\AsyncAWS\Tests\Integration;

use AsyncAws\S3\ValueObject\AwsObject;
use Flow\Filesystem\Bridge\AsyncAWS\Tests\Double\RecordingS3Client;
use Flow\Filesystem\Exception\FileChangedException;
use Flow\Filesystem\Exception\FileExistsException;
use Flow\Filesystem\Exception\RuntimeException;
use Flow\Filesystem\FileStatus;
use Flow\Filesystem\Path\Filter\OnlyFiles;
use Flow\Filesystem\Tests\Context\GlobMatrixContext;
use Generator;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\Attributes\TestWith;

use function array_map;
use function bin2hex;
use function file_get_contents;
use function Flow\Filesystem\Bridge\AsyncAWS\DSL\aws_s3_filesystem;
use function Flow\Filesystem\Bridge\AsyncAWS\DSL\aws_s3_filesystem_options;
use function Flow\Filesystem\DSL\path;
use function fopen;
use function gzencode;
use function iterator_to_array;
use function random_bytes;
use function sort;
use function str_repeat;
use function strlen;
use function substr;

final class AsyncAWSS3FilesystemTest extends AsyncAWSS3TestCase
{
    public static function glob_matrix(): Generator
    {
        yield from GlobMatrixContext::patterns();
    }

    /**
     * @param list<string> $expected
     */
    #[DataProvider('glob_matrix')]
    public function test_list_agrees_with_the_shared_glob_matrix(string $pattern, array $expected): void
    {
        $fs = aws_s3_filesystem($this->bucket(), $this->s3Client());

        foreach (GlobMatrixContext::files() as $file) {
            $fs
                ->writeTo(path('aws-s3://' . $file))
                ->append($file)
                ->close();
        }

        $listed = array_map(
            static fn(FileStatus $status): string => substr($status->path->uri(), strlen('aws-s3://')),
            iterator_to_array($fs->list(path('aws-s3://' . $pattern), new OnlyFiles()), false),
        );
        sort($listed);

        static::assertSame($expected, $listed);
    }

    public function test_appending_to_existing_5mb_blob(): void
    {
        $fs = aws_s3_filesystem($this->bucket(), $this->s3Client());

        $fs
            ->writeTo(path('aws-s3://var/file.txt'))
            ->append(str_repeat('a', 1024 * 1024 * 5))
            ->close();

        $fs->appendTo(path('aws-s3://var/file.txt'))->append("This is second line\n")->close();

        $status = $fs->status(path('aws-s3://var/file.txt'));
        static::assertNotNull($status);
        static::assertTrue($status->isFile());
        static::assertFalse($status->isDirectory());

        static::assertSame(str_repeat('a', 1024), $fs->readFrom(path('aws-s3://var/file.txt'))->read(1024, 0));
        static::assertStringEndsWith("This is second line\n", $fs->readFrom(path('aws-s3://var/file.txt'))->read(
            58,
            1024 * 1024 * 5,
        ));

        $fs->rm(path('aws-s3://var/file.txt'));
    }

    public function test_appending_to_existing_blob(): void
    {
        $fs = aws_s3_filesystem($this->bucket(), $this->s3Client());

        $fs->writeTo(path('aws-s3://var/file.txt'))->append("This is first line\n")->close();

        $fs->appendTo(path('aws-s3://var/file.txt'))->append("This is second line\n")->close();

        $status = $fs->status(path('aws-s3://var/file.txt'));
        static::assertNotNull($status);
        static::assertTrue($status->isFile());
        static::assertFalse($status->isDirectory());
        static::assertSame(<<<'TXT'
            This is first line
            This is second line

            TXT, $fs->readFrom(path('aws-s3://var/file.txt'))->content());

        $fs->rm(path('aws-s3://var/file.txt'));
    }

    public function test_appending_to_an_object_with_a_gzip_label_keeps_its_stored_bytes(): void
    {
        $first = (string) gzencode(str_repeat("first\n", 100));
        $second = (string) gzencode(str_repeat("second\n", 100));
        $this
            ->s3Client()
            ->putObject([
                'Bucket' => $this->bucket(),
                'Key' => 'file.gz',
                'Body' => $first,
                'ContentEncoding' => 'gzip',
            ])
            ->resolve();
        $fs = aws_s3_filesystem($this->bucket(), $this->s3Client());

        $fs->appendTo(path('aws-s3://file.gz'))->append($second)->close();

        static::assertSame(strlen($first . $second), $fs->readFrom(path('aws-s3://file.gz'))->size());
        static::assertSame(bin2hex($first . $second), bin2hex($fs->readFrom(path('aws-s3://file.gz'))->content()));
    }

    public function test_appending_nothing_to_an_empty_blob_leaves_only_that_blob(): void
    {
        $fs = aws_s3_filesystem($this->bucket(), $this->s3Client());
        $fs->writeTo(path('aws-s3://var/empty.txt'))->close();

        $fs->appendTo(path('aws-s3://var/empty.txt'))->close();

        static::assertSame(
            ['var/empty.txt'],
            array_map(
                static fn(AwsObject $object): ?string => $object->getKey(),
                iterator_to_array(
                    $this->s3Client()->listObjectsV2(['Bucket' => $this->bucket(), 'Prefix' => 'var/'])->getContents(),
                    false,
                ),
            ),
        );
        static::assertSame('', $fs->readFrom(path('aws-s3://var/empty.txt'))->content());
    }

    public function test_create_of_existing_path_throws_at_close(): void
    {
        $fs = aws_s3_filesystem($this->bucket(), $this->s3Client());
        $fs->create(path('aws-s3://claim.txt'))->append('first')->close();

        try {
            $fs->create(path('aws-s3://claim.txt'))->append('second')->close();
            static::fail('Expected the second create to be refused');
        } catch (FileExistsException) {
        }

        static::assertSame('first', $fs->readFrom(path('aws-s3://claim.txt'))->content());
    }

    public function test_second_close_is_a_no_op(): void
    {
        $fs = aws_s3_filesystem($this->bucket(), $this->s3Client());
        $stream = $fs->writeTo(path('aws-s3://var/closed-twice.txt'))->append('once');

        $stream->close();
        $stream->close();

        static::assertSame('once', $fs->readFrom(path('aws-s3://var/closed-twice.txt'))->content());
    }

    public function test_file_status_on_existing_file(): void
    {
        $fs = aws_s3_filesystem($this->bucket(), $this->s3Client());

        $resource = fopen(__DIR__ . '/Fixtures/orders.csv', 'rb');
        static::assertNotFalse($resource);
        $stream = $fs->writeTo(path('aws-s3://orders.csv'))->fromResource($resource);
        $stream->close();

        static::assertTrue($fs->status(path('aws-s3://orders.csv'))?->isFile());
    }

    public function test_file_status_on_existing_folder(): void
    {
        $fs = aws_s3_filesystem($this->bucket(), $this->s3Client());

        $resource = fopen(__DIR__ . '/Fixtures/orders.csv', 'rb');
        static::assertNotFalse($resource);
        $fs->writeTo(path('aws-s3://var/nested/orders.csv'))->fromResource($resource)->close();

        static::assertTrue($fs->status(path('aws-s3://var/nested'))?->isDirectory());
        static::assertTrue($fs->status(path('aws-s3://var/nested/'))?->isDirectory());
    }

    public function test_file_status_on_non_existing_file(): void
    {
        $fs = aws_s3_filesystem($this->bucket(), $this->s3Client());

        static::assertNull($fs->status(path('aws-s3://var/nested/orders.csv')));
    }

    public function test_file_status_on_non_existing_folder(): void
    {
        $fs = aws_s3_filesystem($this->bucket(), $this->s3Client());

        static::assertNull($fs->status(path('aws-s3://var/non-existing-folder/')));
    }

    public function test_file_status_on_non_existing_pattern(): void
    {
        $fs = aws_s3_filesystem($this->bucket(), $this->s3Client());

        static::assertNull($fs->status(path('aws-s3://var/non-existing-folder/*')));
    }

    public function test_file_status_on_partial_path(): void
    {
        $fs = aws_s3_filesystem($this->bucket(), $this->s3Client());

        $resource = fopen(__DIR__ . '/Fixtures/orders.csv', 'rb');
        static::assertNotFalse($resource);
        $stream = $fs->writeTo(path('aws-s3://var/some_path_to/file.txt'))->fromResource($resource);
        $stream->close();

        static::assertNull($fs->status(path('aws-s3://var/some_path')));
    }

    public function test_file_status_on_pattern(): void
    {
        $fs = aws_s3_filesystem($this->bucket(), $this->s3Client());

        $resource = fopen(__DIR__ . '/Fixtures/orders.csv', 'rb');
        static::assertNotFalse($resource);
        $stream = $fs->writeTo(path('aws-s3://var/some_path_to/file.txt'))->fromResource($resource);
        $stream->close();

        $status = $fs->status(path('aws-s3://var/some_path_to/*.txt'));
        static::assertNotNull($status);
        static::assertTrue($status->isFile());
        static::assertSame('aws-s3://var/some_path_to/file.txt', $status->path->uri());
    }

    public function test_file_status_on_root_folder(): void
    {
        $fs = aws_s3_filesystem($this->bucket(), $this->s3Client());

        static::assertTrue($fs->status(path('aws-s3:///'))?->isDirectory());
    }

    public function test_move_blob(): void
    {
        $fs = aws_s3_filesystem($this->bucket(), $this->s3Client());

        $fs->writeTo(path('aws-s3://var/file.txt'))->append('Hello, World!')->close();

        $fs->mv(path('aws-s3://var/file.txt'), path('aws-s3://var/file_mv.txt'));

        static::assertNull($fs->status(path('aws-s3://var/file.txt')));
        static::assertSame('Hello, World!', $fs->readFrom(path('aws-s3://var/file_mv.txt'))->content());
    }

    public function test_mv_of_an_object_above_copy_part_size(): void
    {
        $fs = aws_s3_filesystem(
            $this->bucket(),
            $this->s3Client(),
            aws_s3_filesystem_options()->withCopyPartSize(5 * 1024 * 1024),
        );
        $content = random_bytes(12 * 1024 * 1024);
        $fs->writeTo(path('aws-s3://var/large.bin'))->append($content)->close();

        $fs->mv(path('aws-s3://var/large.bin'), path('aws-s3://var/large_mv.bin'));

        static::assertNull($fs->status(path('aws-s3://var/large.bin')));
        static::assertSame($content, $fs->readFrom(path('aws-s3://var/large_mv.bin'))->content());
    }

    #[TestWith(['a b#c%41.csv', 16])]
    #[TestWith(['żółć+100%.csv', 6 * 1024 * 1024])]
    public function test_round_trip_of_a_name_with_reserved_url_characters(string $name, int $size): void
    {
        $fs = aws_s3_filesystem(
            $this->bucket(),
            $this->s3Client(),
            aws_s3_filesystem_options()->withCopyPartSize(5 * 1024 * 1024),
        );
        $content = random_bytes($size);
        $fs
            ->writeTo(path('aws-s3://reserved/' . $name))
            ->append($content)
            ->close();

        $fs->mv(path('aws-s3://reserved/' . $name), path('aws-s3://moved/' . $name));

        static::assertTrue($content === $fs->readFrom(path('aws-s3://moved/' . $name))->content());
        static::assertNull($fs->status(path('aws-s3://reserved/' . $name)));
        static::assertSame(
            ['/moved/' . $name],
            array_map(
                static fn(FileStatus $status): string => $status->path->path(),
                iterator_to_array($fs->list(path('aws-s3://moved/*')), false),
            ),
        );
        static::assertTrue($fs->rm(path('aws-s3://moved/' . $name)));
        static::assertNull($fs->status(path('aws-s3://moved/' . $name)));
    }

    public function test_append_to_an_object_above_copy_part_size(): void
    {
        $fs = aws_s3_filesystem(
            $this->bucket(),
            $this->s3Client(),
            aws_s3_filesystem_options()->withCopyPartSize(5 * 1024 * 1024),
        );
        $content = random_bytes(12 * 1024 * 1024);
        $fs->writeTo(path('aws-s3://var/large.bin'))->append($content)->close();

        $fs->appendTo(path('aws-s3://var/large.bin'))->append('tail')->close();

        static::assertSame($content . 'tail', $fs->readFrom(path('aws-s3://var/large.bin'))->content());
        static::assertNull($fs->status(path('aws-s3://var/large.bin/_flow_php_append_')));
    }

    public function test_append_without_bytes_keeps_the_content(): void
    {
        $fs = aws_s3_filesystem(
            $this->bucket(),
            $this->s3Client(),
            aws_s3_filesystem_options()->withCopyPartSize(5 * 1024 * 1024),
        );
        $content = random_bytes(12 * 1024 * 1024);
        $fs->writeTo(path('aws-s3://var/large.bin'))->append($content)->close();

        $fs->appendTo(path('aws-s3://var/large.bin'))->close();

        static::assertSame($content, $fs->readFrom(path('aws-s3://var/large.bin'))->content());
    }

    public function test_not_removing_a_content_when_its_not_a_full_folder_path_pattern(): void
    {
        $fs = aws_s3_filesystem($this->bucket(), $this->s3Client());

        $resource1 = fopen(__DIR__ . '/Fixtures/orders.csv', 'rb');
        static::assertNotFalse($resource1);
        $fs->writeTo(path('aws-s3://var/nested/orders/orders.txt'))->fromResource($resource1)->close();

        $resource2 = fopen(__DIR__ . '/Fixtures/orders.csv', 'rb');
        static::assertNotFalse($resource2);
        $fs->writeTo(path('aws-s3://var/nested/orders/orders.csv'))->fromResource($resource2)->close();

        $resource3 = fopen(__DIR__ . '/Fixtures/orders.csv', 'rb');
        static::assertNotFalse($resource3);
        $fs->writeTo(path('aws-s3://var/nested/orders/orders_01.csv'))->fromResource($resource3)->close();

        static::assertTrue($fs->status(path('aws-s3://var/nested/orders/orders.csv'))?->isFile());
        static::assertTrue($fs->status(path('aws-s3://var/nested/orders/orders_01.csv'))?->isFile());

        static::assertFalse($fs->rm(path('aws-s3://var/nested/orders/ord')));
    }

    public function test_remove_file_when_exists(): void
    {
        $fs = aws_s3_filesystem($this->bucket(), $this->s3Client());

        $stream = $fs->writeTo(path('aws-s3://var/flow-fs-test/remove_file_when_exists.txt'));
        $stream->append('some data to make file not empty');
        $stream->close();

        static::assertTrue($fs->status($stream->path())?->isFile());

        static::assertTrue($fs->rm($stream->path()));
        static::assertNull($fs->status($stream->path()));
    }

    public function test_remove_pattern(): void
    {
        $fs = aws_s3_filesystem($this->bucket(), $this->s3Client());

        $fs
            ->writeTo(path('aws-s3://var/flow-fs-test-directory/remove_file_when_exists.txt'))
            ->append('some data to make file not empty')
            ->close();
        $fs
            ->writeTo(path('aws-s3://var/flow-fs-test-directory/remove_file_when_exists.md'))
            ->append('some data to make file not empty')
            ->close();

        static::assertTrue($fs->status(path('aws-s3://var/flow-fs-test-directory/'))?->isDirectory());
        static::assertTrue(
            $fs->status(path('aws-s3://var/flow-fs-test-directory/remove_file_when_exists.txt'))?->isFile(),
        );
        $fs->rm(path('aws-s3://var/flow-fs-test-directory/*.txt'));
        static::assertTrue($fs->status(path('aws-s3://var/flow-fs-test-directory/'))?->isDirectory());
        static::assertNull($fs->status(path('aws-s3://var/flow-fs-test-directory/remove_file_when_exists.txt')));
        $fs->rm(path('aws-s3://var/flow-fs-test-directory/'));
    }

    public function test_removing_folder_removes_its_marker(): void
    {
        $fs = aws_s3_filesystem($this->bucket(), $this->s3Client());
        $this->s3Client()->putObject(['Bucket' => $this->bucket(), 'Key' => 'marked/', 'Body' => ''])->resolve();
        $fs->writeTo(path('aws-s3://marked/orders.csv'))->append('id')->close();

        static::assertTrue($fs->rm(path('aws-s3://marked')));
        static::assertSame([], iterator_to_array($fs->list(path('aws-s3://marked/'))));
    }

    public function test_removing_folder_without_recursion_refuses_non_empty_folder(): void
    {
        $fs = aws_s3_filesystem($this->bucket(), $this->s3Client());
        $this->s3Client()->putObject(['Bucket' => $this->bucket(), 'Key' => 'marked/', 'Body' => ''])->resolve();
        $fs->writeTo(path('aws-s3://marked/orders.csv'))->append('id')->close();

        try {
            $fs->rm(path('aws-s3://marked'), false);
            static::fail('Expected a non-empty folder to be refused');
        } catch (RuntimeException) {
        }

        static::assertCount(2, iterator_to_array($fs->list(path('aws-s3://marked/'))));
    }

    public function test_removing_folder_without_recursion_removes_folder_holding_only_its_marker(): void
    {
        $fs = aws_s3_filesystem($this->bucket(), $this->s3Client());
        $this->s3Client()->putObject(['Bucket' => $this->bucket(), 'Key' => 'marked/', 'Body' => ''])->resolve();

        static::assertTrue($fs->rm(path('aws-s3://marked'), false));
        static::assertSame([], iterator_to_array($fs->list(path('aws-s3://marked/'))));
    }

    public function test_removing_folder(): void
    {
        $fs = aws_s3_filesystem($this->bucket(), $this->s3Client());

        $resource1 = fopen(__DIR__ . '/Fixtures/orders.csv', 'rb');
        static::assertNotFalse($resource1);
        $fs->writeTo(path('aws-s3://var/orders.csv'))->fromResource($resource1)->close();

        $resource2 = fopen(__DIR__ . '/Fixtures/orders.csv', 'rb');
        static::assertNotFalse($resource2);
        $fs->writeTo(path('aws-s3://var/nested/orders/orders.csv'))->fromResource($resource2)->close();

        $resource3 = fopen(__DIR__ . '/Fixtures/orders.csv', 'rb');
        static::assertNotFalse($resource3);
        $fs->writeTo(path('aws-s3://var/nested/orders/orders_01.csv'))->fromResource($resource3)->close();

        static::assertTrue($fs->status(path('aws-s3://var/nested/orders/orders.csv'))?->isFile());
        static::assertTrue($fs->status(path('aws-s3://var/nested/orders/orders_01.csv'))?->isFile());

        $fs->rm(path('aws-s3://var/nested/orders'));

        static::assertTrue($fs->status(path('aws-s3://var/orders.csv'))?->isFile());
        static::assertNull($fs->status(path('aws-s3://var/nested/orders/orders.csv')));
        static::assertNull($fs->status(path('aws-s3://var/nested/orders/orders_01.csv')));
    }

    public function test_removing_folder_pattern(): void
    {
        $fs = aws_s3_filesystem($this->bucket(), $this->s3Client());

        $resource1 = fopen(__DIR__ . '/Fixtures/orders.csv', 'rb');
        static::assertNotFalse($resource1);
        $fs->writeTo(path('aws-s3://var/nested/orders/orders.txt'))->fromResource($resource1)->close();

        $resource2 = fopen(__DIR__ . '/Fixtures/orders.csv', 'rb');
        static::assertNotFalse($resource2);
        $fs->writeTo(path('aws-s3://var/nested/orders/orders.csv'))->fromResource($resource2)->close();

        $resource3 = fopen(__DIR__ . '/Fixtures/orders.csv', 'rb');
        static::assertNotFalse($resource3);
        $fs->writeTo(path('aws-s3://var/nested/orders/orders_01.csv'))->fromResource($resource3)->close();

        static::assertTrue($fs->status(path('aws-s3://var/nested/orders/orders.csv'))?->isFile());
        static::assertTrue($fs->status(path('aws-s3://var/nested/orders/orders_01.csv'))?->isFile());

        $fs->rm(path('aws-s3://var/nested/orders/*.csv'));

        static::assertTrue($fs->status(path('aws-s3://var/nested/orders/orders.txt'))?->isFile());
        static::assertNull($fs->status(path('aws-s3://var/nested/orders/orders.csv')));
        static::assertNull($fs->status(path('aws-s3://var/nested/orders/orders_01.csv')));
    }

    public function test_that_scan_sort_files_by_path_names(): void
    {
        $fs = aws_s3_filesystem($this->bucket(), $this->s3Client());

        $fs->writeTo(path('aws-s3://multi_partitions/date=2022-01-01/country=de/file.txt'))->append('test')->close();
        $fs->writeTo(path('aws-s3://multi_partitions/date=2022-01-01/country=pl/file.txt'))->append('test')->close();
        $fs->writeTo(path('aws-s3://multi_partitions/date=2022-01-02/country=de/file.txt'))->append('test')->close();
        $fs->writeTo(path('aws-s3://multi_partitions/date=2022-01-02/country=pl/file.txt'))->append('test')->close();
        $fs->writeTo(path('aws-s3://multi_partitions/date=2022-01-03/country=de/file.txt'))->append('test')->close();
        $fs->writeTo(path('aws-s3://multi_partitions/date=2022-01-03/country=pl/file.txt'))->append('test')->close();
        $fs->writeTo(path('aws-s3://multi_partitions/date=2022-01-04/country=de/file.txt'))->append('test')->close();
        $fs->writeTo(path('aws-s3://multi_partitions/date=2022-01-04/country=pl/file.txt'))->append('test')->close();
        $fs->writeTo(path('aws-s3://multi_partitions/date=2022-01-05/country=de/file.txt'))->append('test')->close();
        $fs->writeTo(path('aws-s3://multi_partitions/date=2022-01-05/country=pl/file.txt'))->append('test')->close();

        $paths = iterator_to_array($fs->list(path('aws-s3://multi_partitions/**/*.txt')));

        static::assertTrue($fs->status(path('aws-s3://multi_partitions/**/*.txt'))?->isFile());

        $uris = array_map(static fn(FileStatus $s): string => $s->path->uri(), $paths);
        static::assertSame(
            [
                path('aws-s3://multi_partitions/date=2022-01-01/country=de/file.txt')->uri(),
                path('aws-s3://multi_partitions/date=2022-01-01/country=pl/file.txt')->uri(),
                path('aws-s3://multi_partitions/date=2022-01-02/country=de/file.txt')->uri(),
                path('aws-s3://multi_partitions/date=2022-01-02/country=pl/file.txt')->uri(),
                path('aws-s3://multi_partitions/date=2022-01-03/country=de/file.txt')->uri(),
                path('aws-s3://multi_partitions/date=2022-01-03/country=pl/file.txt')->uri(),
                path('aws-s3://multi_partitions/date=2022-01-04/country=de/file.txt')->uri(),
                path('aws-s3://multi_partitions/date=2022-01-04/country=pl/file.txt')->uri(),
                path('aws-s3://multi_partitions/date=2022-01-05/country=de/file.txt')->uri(),
                path('aws-s3://multi_partitions/date=2022-01-05/country=pl/file.txt')->uri(),
            ],
            $uris,
        );
    }

    public function test_tmp_dir(): void
    {
        $fs = aws_s3_filesystem($this->bucket(), $this->s3Client());

        static::assertSame('aws-s3://_$azure_flow_tmp$/', $fs->getSystemTmpDir()->uri());
    }

    public function test_tmp_dir_status(): void
    {
        $fs = aws_s3_filesystem($this->bucket(), $this->s3Client());

        static::assertTrue($fs->status($fs->getSystemTmpDir())?->isDirectory());
    }

    public function test_write_to_tmp_dir(): void
    {
        $fs = aws_s3_filesystem($this->bucket(), $this->s3Client());

        $stream = $fs->writeTo($filePath = $fs->getSystemTmpDir()->suffix('file.txt'));
        $stream->append('Hello, World!');
        $stream->close();

        static::assertTrue($fs->status($filePath)?->isFile());
        static::assertSame('Hello, World!', $fs->readFrom($filePath)->content());

        $fs->rm($filePath);
    }

    public function test_write_to_tmp_dir_as_to_a_file(): void
    {
        $fs = aws_s3_filesystem($this->bucket(), $this->s3Client());

        $this->expectExceptionMessageIsOrContains('Cannot write to system tmp directory');

        $fs->writeTo($fs->getSystemTmpDir());
    }

    public function test_writing_to_aws_s3_storage(): void
    {
        $fs = aws_s3_filesystem($this->bucket(), $this->s3Client());

        $stream = $fs->writeTo(path('aws-s3://file.txt'));
        $stream->append('Hello, World!');
        $stream->close();

        $status = $fs->status(path('aws-s3://file.txt'));
        static::assertNotNull($status);
        static::assertTrue($status->isFile());
        static::assertFalse($status->isDirectory());
        static::assertSame('Hello, World!', $fs->readFrom(path('aws-s3://file.txt'))->content());

        $fs->rm(path('aws-s3://file.txt'));
    }

    public function test_writing_to_to_aws_s3_from_resources(): void
    {
        $fs = aws_s3_filesystem($this->bucket(), $this->s3Client());

        $stream = $fs->writeTo(path('aws-s3://orders.csv'));
        $resource = fopen(__DIR__ . '/Fixtures/orders.csv', 'rb');
        static::assertNotFalse($resource);
        $stream->fromResource($resource);
        $stream->close();

        $status = $fs->status(path('aws-s3://orders.csv'));
        static::assertNotNull($status);
        static::assertTrue($status->isFile());
        static::assertFalse($status->isDirectory());
        static::assertSame(
            file_get_contents(__DIR__ . '/Fixtures/orders.csv'),
            $fs->readFrom(path('aws-s3://orders.csv'))->content(),
        );

        $fs->rm(path('aws-s3://orders.csv'));
    }

    public function test_writing_to_to_s3_using_blocks(): void
    {
        $fs = aws_s3_filesystem($this->bucket(), $this->s3Client());

        $stream = $fs->writeTo(path('aws-s3://block_blob.csv'));

        $string5Mb = str_repeat('a', 1024 * 1024 * 5);

        for ($i = 0; $i < 10; $i++) {
            $stream->append($string5Mb . "\n");
        }

        $stream->close();

        $status = $fs->status(path('aws-s3://block_blob.csv'));
        static::assertNotNull($status);
        static::assertTrue($status->isFile());
        static::assertFalse($status->isDirectory());

        $fs->rm(path('aws-s3://block_blob.csv'));
    }

    public function test_chained_replaces(): void
    {
        $fs = aws_s3_filesystem(
            $this->bucket(),
            $this->s3Client(),
            aws_s3_filesystem_options()->withConditionalWrites(),
        );
        $path = path('aws-s3://state.txt');
        $this->givenFileExists($path, 'one');

        $second = $fs->replace($path, $fs->readFrom($path)->version());
        $second->append('two')->close();
        $third = $fs->replace($path, $second->version());
        $third->append('three')->close();

        static::assertSame('three', $fs->readFrom($path)->content());
        static::assertSame($third->version(), $fs->readFrom($path)->version());
    }

    public function test_replace_of_a_stale_version_keeps_the_object(): void
    {
        $fs = aws_s3_filesystem(
            $this->bucket(),
            $this->s3Client(),
            aws_s3_filesystem_options()->withConditionalWrites(),
        );
        $path = path('aws-s3://state.txt');
        $this->givenFileExists($path, 'one');
        $stream = $fs->replace($path, $fs->readFrom($path)->version());
        $stream->append('mine');
        $this->givenFileExists($path, 'theirs');

        try {
            $stream->close();
            static::fail('Expected the stale version to be refused');
        } catch (FileChangedException) {
        }

        static::assertSame('theirs', $fs->readFrom($path)->content());
    }

    public function test_replace_of_a_removed_object_does_not_create_it(): void
    {
        $fs = aws_s3_filesystem(
            $this->bucket(),
            $this->s3Client(),
            aws_s3_filesystem_options()->withConditionalWrites(),
        );
        $path = path('aws-s3://state.txt');
        $this->givenFileExists($path, 'one');
        $stream = $fs->replace($path, $fs->readFrom($path)->version());
        $fs->rm($path);

        try {
            $stream->append('mine')->close();
            static::fail('Expected the removed object to be refused');
        } catch (FileChangedException) {
        }

        static::assertNull($fs->status($path));
    }

    public function test_a_read_refuses_an_object_that_changed_since_the_first_read(): void
    {
        $path = path('aws-s3://state.txt');
        $this->givenFileExists($path, 'one');
        $stream = aws_s3_filesystem($this->bucket(), $this->s3Client())->readFrom($path);
        $stream->read(1, 0);
        $this->givenFileExists($path, 'two');

        $this->expectException(FileChangedException::class);

        $stream->read(1, 1);
    }

    public function test_append_to_keeps_the_bytes_of_another_writer(): void
    {
        $fs = aws_s3_filesystem(
            $this->bucket(),
            $this->s3Client(),
            aws_s3_filesystem_options()->withConditionalWrites(),
        );
        $path = path('aws-s3://log.txt');
        $this->givenFileExists($path, 'one');
        $stream = $fs->appendTo($path);
        $stream->append('mine');
        $this->givenFileExists($path, 'theirs');

        try {
            $stream->close();
            static::fail('Expected the append to a changed object to be refused');
        } catch (FileChangedException) {
        }

        static::assertSame('theirs', $fs->readFrom($path)->content());
    }

    public function test_append_to_a_missing_key_keeps_a_key_that_appears(): void
    {
        $fs = aws_s3_filesystem(
            $this->bucket(),
            $this->s3Client(),
            aws_s3_filesystem_options()->withConditionalWrites(),
        );
        $path = path('aws-s3://log.txt');
        $stream = $fs->appendTo($path);
        $stream->append('mine');
        $this->givenFileExists($path, 'theirs');

        try {
            $stream->close();
            static::fail('Expected the append to a key that appeared to be refused');
        } catch (FileChangedException) {
        }

        static::assertSame('theirs', $fs->readFrom($path)->content());
    }

    public function test_mv_refuses_a_source_that_changes_before_the_copy(): void
    {
        $client = new RecordingS3Client($this->s3Client()->getConfiguration());
        $fs = aws_s3_filesystem($this->bucket(), $client);
        $this->givenFileExists(path('aws-s3://src.txt'), 'one');
        $client->beforeCopyObject = fn() => $this->givenFileExists(path('aws-s3://src.txt'), 'theirs');

        try {
            $fs->mv(path('aws-s3://src.txt'), path('aws-s3://dst.txt'));
            static::fail('Expected the changed source to fail the move');
        } catch (FileChangedException) {
        }

        static::assertSame('theirs', $fs->readFrom(path('aws-s3://src.txt'))->content());
        static::assertNull($fs->status(path('aws-s3://dst.txt')));
    }

    public function test_mv_refuses_a_source_that_changes_before_the_delete(): void
    {
        $client = new RecordingS3Client($this->s3Client()->getConfiguration());
        $fs = aws_s3_filesystem($this->bucket(), $client, aws_s3_filesystem_options()->withConditionalWrites());
        $this->givenFileExists(path('aws-s3://src.txt'), 'one');
        $client->beforeDeleteObject = fn() => $this->givenFileExists(path('aws-s3://src.txt'), 'theirs');

        try {
            $fs->mv(path('aws-s3://src.txt'), path('aws-s3://dst.txt'));
            static::fail('Expected the changed source to fail the move');
        } catch (FileChangedException) {
        }

        static::assertSame('theirs', $fs->readFrom(path('aws-s3://src.txt'))->content());
        static::assertNull($fs->status(path('aws-s3://dst.txt')));
    }

    public function test_mv_keeps_the_target_when_the_source_is_gone_before_the_delete(): void
    {
        $client = new RecordingS3Client($this->s3Client()->getConfiguration());
        $fs = aws_s3_filesystem($this->bucket(), $client, aws_s3_filesystem_options()->withConditionalWrites());
        $this->givenFileExists(path('aws-s3://src.txt'), 'one');
        $client->beforeDeleteObject = function (): void {
            $this->s3Client()->deleteObject(['Bucket' => $this->bucket(), 'Key' => 'src.txt'])->resolve();
        };

        static::assertTrue($fs->mv(path('aws-s3://src.txt'), path('aws-s3://dst.txt')));
        static::assertSame('one', $fs->readFrom(path('aws-s3://dst.txt'))->content());
    }

    public function test_an_abandoned_stream_leaves_no_upload_behind(): void
    {
        $stream = aws_s3_filesystem($this->bucket(), $this->s3Client())->writeTo(path('aws-s3://partial.txt'));
        $stream->append('partial');
        unset($stream);

        static::assertSame(
            [],
            iterator_to_array($this->s3Client()->listMultipartUploads(['Bucket' => $this->bucket()])->getUploads()),
        );
    }
}
