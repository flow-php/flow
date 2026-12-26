<?php

declare(strict_types=1);

namespace Flow\Filesystem\Bridge\Azure\Tests\Integration;

use Closure;
use Flow\Azure\SDK\BlobService\BlockBlob\Block;
use Flow\Azure\SDK\BlobService\BlockBlob\BlockList;
use Flow\Azure\SDK\BlobService\BlockBlob\BlockState;
use Flow\Azure\SDK\BlobService\CopyBlob\CopyBlobOptions;
use Flow\Azure\SDK\BlobService\DeleteBlob\DeleteBlobOptions;
use Flow\Azure\SDK\BlobService\PutBlockBlobBlock\PutBlockBlobBlockOptions;
use Flow\Azure\SDK\BlobService\PutBlockBlobBlockList\PutBlockBlobBlockListOptions;
use Flow\Azure\SDK\BlobServiceInterface;
use Flow\Azure\SDK\Exception\AzureException;
use Flow\Filesystem\Bridge\Azure\Options;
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
use function Flow\Filesystem\Bridge\Azure\DSL\azure_filesystem;
use function Flow\Filesystem\Bridge\Azure\DSL\azure_filesystem_options;
use function Flow\Filesystem\DSL\path;
use function Flow\Types\DSL\type_string;
use function fopen;
use function iterator_to_array;
use function random_bytes;
use function sort;
use function str_repeat;
use function strlen;
use function substr;

final class AzureBlobFilesystemTest extends AzureBlobServiceTestCase
{
    /**
     * @return Generator<string, array{Closure(BlobServiceInterface, string): mixed}>
     */
    public static function conditional_requests(): Generator
    {
        yield 'Copy Blob From URL' => [
            static fn(BlobServiceInterface $service, string $etag): mixed => $service->copyBlob(
                'source.txt',
                'target.txt',
                new CopyBlobOptions()->withSourceIfMatch($etag),
            ),
        ];
        yield 'Put Block From URL' => [
            static function (BlobServiceInterface $service, string $etag): void {
                $service->putBlockBlobBlockFromBlob(
                    'target.txt',
                    bin2hex('block-01'),
                    'source.txt',
                    0,
                    4,
                    new PutBlockBlobBlockOptions()->withSourceIfMatch($etag),
                );
            },
        ];
        yield 'Delete Blob' => [
            static function (BlobServiceInterface $service, string $etag): void {
                $service->deleteBlob('source.txt', new DeleteBlobOptions()->withIfMatch($etag));
            },
        ];
    }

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
        $fs = azure_filesystem($this->blobService('flow-php'));

        foreach (GlobMatrixContext::files() as $file) {
            $fs
                ->writeTo(path('azure-blob://' . $file))
                ->append($file)
                ->close();
        }

        $listed = array_map(
            static fn(FileStatus $status): string => substr($status->path->uri(), strlen('azure-blob://')),
            iterator_to_array($fs->list(path('azure-blob://' . $pattern), new OnlyFiles()), false),
        );
        sort($listed);

        static::assertSame($expected, $listed);
    }

    public function test_configured_service_with_http_limits_writes_and_reads(): void
    {
        $this->blobService('flow-php');
        $fs = azure_filesystem([
            'account_name' => type_string()->assert($_ENV['AZURITE_ACCOUNT_NAME']),
            'container' => 'flow-php',
            'shared_key' => type_string()->assert($_ENV['AZURITE_ACCOUNT_KEY']),
            'url' => ['azurite' => [
                'host' => type_string()->assert($_ENV['AZURITE_HOST']),
                'port' => type_string()->assert($_ENV['AZURITE_BLOB_PORT']),
                'https' => false,
            ]],
            'http' => ['timeout' => 5, 'max_duration' => 30, 'max_retries' => 1],
        ]);
        $content = random_bytes(6 * 1024 * 1024);

        $fs->writeTo(path('azure-blob://limits.bin'))->append($content)->close();

        static::assertSame($content, $fs->readFrom(path('azure-blob://limits.bin'))->content());
    }

    public function test_appending_to_existing_blob(): void
    {
        $fs = azure_filesystem($this->blobService('flow-php'));

        $stream = $fs->writeTo(path('azure-blob://file.txt'));
        $stream->append("This is first line\n");
        $stream->close();

        $stream = $fs->appendTo(path('azure-blob://file.txt'));
        $stream->append("This is second line\n");
        $stream->close();

        $status = $fs->status(path('azure-blob://file.txt'));
        static::assertNotNull($status);
        static::assertTrue($status->isFile());
        static::assertFalse($status->isDirectory());
        static::assertSame(<<<'TXT'
            This is first line
            This is second line

            TXT, $fs->readFrom(path('azure-blob://file.txt'))->content());

        $fs->rm(path('azure-blob://file.txt'));
    }

    public function test_appending_to_existing_block_blob_new_blocks(): void
    {
        $fs = azure_filesystem($this->blobService('flow-php'), new Options()->withBlockSize(1024));

        $stream = $fs->writeTo(path('azure-blob://file.txt'));
        $output = '';

        for ($i = 0; $i < 10; $i++) {
            $output .= str_repeat('a', 1024) . "\n";
            $stream->append(str_repeat('a', 1024) . "\n");
        }
        $stream->close();

        $stream = $fs->appendTo(path('azure-blob://file.txt'));

        for ($i = 0; $i < 10; $i++) {
            $output .= str_repeat('n', 1024) . "\n";
            $stream->append(str_repeat('n', 1024) . "\n");
        }
        $stream->close();

        $status = $fs->status(path('azure-blob://file.txt'));
        static::assertNotNull($status);
        static::assertTrue($status->isFile());
        static::assertFalse($status->isDirectory());
        static::assertSame($output, $fs->readFrom(path('azure-blob://file.txt'))->content());

        $fs->rm(path('azure-blob://file.txt'));
    }

    public function test_appending_to_existing_non_block_blob_new_blocks(): void
    {
        $fs = azure_filesystem($this->blobService('flow-php'), new Options()->withBlockSize(1024));

        $stream = $fs->writeTo(path('azure-blob://file.txt'));
        $stream->append("This is first line\n");
        $stream->close();

        $stream = $fs->appendTo(path('azure-blob://file.txt'));
        $output = "This is first line\n";

        for ($i = 0; $i < 10; $i++) {
            $output .= str_repeat('a', 1024) . "\n";
            $stream->append(str_repeat('a', 1024) . "\n");
        }
        $stream->close();

        $status = $fs->status(path('azure-blob://file.txt'));
        static::assertNotNull($status);
        static::assertTrue($status->isFile());
        static::assertFalse($status->isDirectory());
        static::assertSame($output, $fs->readFrom(path('azure-blob://file.txt'))->content());

        $fs->rm(path('azure-blob://file.txt'));
    }

    public function test_create_of_existing_path_throws_at_close(): void
    {
        $claim = path('azure-blob://claim-' . bin2hex(random_bytes(4)) . '.txt');
        $fs = azure_filesystem($this->blobService('flow-php'));
        $fs->create($claim)->append('first')->close();

        try {
            $fs->create($claim)->append('second')->close();
            static::fail('Expected the second create to be refused');
        } catch (FileExistsException) {
        }

        static::assertSame('first', $fs->readFrom($claim)->content());
    }

    public function test_file_status_on_existing_file(): void
    {
        $fs = azure_filesystem($this->blobService('flow-php'));

        $resource = fopen(__DIR__ . '/Fixtures/orders.csv', 'rb');
        static::assertIsResource($resource);
        $fs->writeTo(path('azure-blob://file.txt'))->fromResource($resource)->close();

        static::assertTrue($fs->status(path('azure-blob://file.txt'))?->isFile());
    }

    public function test_file_status_on_existing_folder(): void
    {
        $fs = azure_filesystem($this->blobService('flow-php'));

        $resource = fopen(__DIR__ . '/Fixtures/orders.csv', 'rb');
        static::assertIsResource($resource);
        $fs->writeTo(path('azure-blob://nested/orders/orders.txt'))->fromResource($resource)->close();

        static::assertTrue($fs->status(path('azure-blob://nested/orders'))?->isDirectory());
        static::assertTrue($fs->status(path('azure-blob://nested/orders/'))?->isDirectory());
    }

    public function test_file_status_on_non_existing_file(): void
    {
        $fs = azure_filesystem($this->blobService('flow-php'));

        static::assertNull($fs->status(path('azure-blob://non-existing-file.txt')));
    }

    public function test_file_status_on_non_existing_folder(): void
    {
        $fs = azure_filesystem($this->blobService('flow-php'));

        static::assertNull($fs->status(path('azure-blob://non-existing-folder/')));
    }

    public function test_file_status_on_non_existing_pattern(): void
    {
        $fs = azure_filesystem($this->blobService('flow-php'));

        static::assertNull($fs->status(path('azure-blob://non-existing-folder/*')));
    }

    public function test_file_status_on_partial_path(): void
    {
        $fs = azure_filesystem($this->blobService('flow-php'));

        $resource = fopen(__DIR__ . '/Fixtures/orders.csv', 'rb');
        static::assertIsResource($resource);
        $fs->writeTo(path('azure-blob://some_path_to/file.txt'))->fromResource($resource)->close();

        static::assertNull($fs->status(path('azure-blob://some_path')));
    }

    public function test_file_status_on_pattern(): void
    {
        $fs = azure_filesystem($this->blobService('flow-php'));

        $resource = fopen(__DIR__ . '/Fixtures/orders.csv', 'rb');
        static::assertIsResource($resource);
        $fs->writeTo(path('azure-blob://some_path_to/file.txt'))->fromResource($resource)->close();

        $status = $fs->status(path('azure-blob://some_path_to/*.txt'));
        static::assertNotNull($status);
        static::assertTrue($status->isFile());
        static::assertSame('azure-blob://some_path_to/file.txt', $status->path->uri());
    }

    public function test_file_status_on_root_folder(): void
    {
        $fs = azure_filesystem($this->blobService('flow-php'));

        static::assertTrue($fs->status(path('azure-blob://'))?->isDirectory());
    }

    public function test_move_blob(): void
    {
        $fs = azure_filesystem($this->blobService('flow-php'));

        $fs->writeTo(path('azure-blob://file.txt'))->append('Hello, World!')->close();

        $fs->mv(path('azure-blob://file.txt'), path('azure-blob://file_mv.txt'));

        static::assertNull($fs->status(path('azure-blob://file.txt')));
        static::assertSame('Hello, World!', $fs->readFrom(path('azure-blob://file_mv.txt'))->content());
    }

    public function test_mv_above_copy_part_size_moves_the_content(): void
    {
        $fs = azure_filesystem(
            $this->blobService('flow-php'),
            azure_filesystem_options()->withCopyPartSize(5 * 1024 * 1024),
        );
        $content = random_bytes(12 * 1024 * 1024);
        $fs->writeTo(path('azure-blob://mv_source.bin'))->append($content)->close();

        $fs->mv(path('azure-blob://mv_source.bin'), path('azure-blob://mv_target.bin'));

        static::assertSame($content, $fs->readFrom(path('azure-blob://mv_target.bin'))->content());
        static::assertNull($fs->status(path('azure-blob://mv_source.bin')));
    }

    #[TestWith([6 * 1024 * 1024])]
    #[TestWith([1024])]
    public function test_mv_of_a_partition_path_with_an_equals_sign_and_spaces(int $size): void
    {
        $fs = azure_filesystem(
            $this->blobService('flow-php'),
            azure_filesystem_options()->withCopyPartSize(5 * 1024 * 1024),
        );
        $content = random_bytes($size);
        $fs->writeTo(path('azure-blob://group=a b/part 1.csv'))->append($content)->close();

        $fs->mv(path('azure-blob://group=a b/part 1.csv'), path('azure-blob://group=b c/part 2.csv'));

        static::assertSame($content, $fs->readFrom(path('azure-blob://group=b c/part 2.csv'))->content());
        static::assertNull($fs->status(path('azure-blob://group=a b/part 1.csv')));
    }

    #[TestWith(['a b#c%41.csv', 16])]
    #[TestWith(['żółć+100%.csv', 6 * 1024 * 1024])]
    public function test_round_trip_of_a_name_with_reserved_url_characters(string $name, int $size): void
    {
        $fs = azure_filesystem(
            $this->blobService('flow-php'),
            azure_filesystem_options()->withCopyPartSize(5 * 1024 * 1024),
        );
        $content = random_bytes($size);
        $fs
            ->writeTo(path('azure-blob://reserved/' . $name))
            ->append($content)
            ->close();

        $fs->mv(path('azure-blob://reserved/' . $name), path('azure-blob://moved/' . $name));

        static::assertTrue($content === $fs->readFrom(path('azure-blob://moved/' . $name))->content());
        static::assertNull($fs->status(path('azure-blob://reserved/' . $name)));
        static::assertSame(
            ['/moved/' . $name],
            array_map(
                static fn(FileStatus $status): string => $status->path->path(),
                iterator_to_array($fs->list(path('azure-blob://moved/*')), false),
            ),
        );
        static::assertTrue($fs->rm(path('azure-blob://moved/*')));
        static::assertNull($fs->status(path('azure-blob://moved/' . $name)));
    }

    #[TestWith([6 * 1024 * 1024])]
    #[TestWith([1024])]
    public function test_mv_keeps_content_type_and_metadata(int $size): void
    {
        $service = $this->blobService('flow-php');
        $blockId = bin2hex(random_bytes(16));
        $service->putBlockBlobBlock('mv_properties_source.csv', $blockId, random_bytes($size), $size);
        $service->putBlockBlobBlockList(
            'mv_properties_source.csv',
            new BlockList(new Block($blockId, BlockState::UNCOMMITTED)),
            new PutBlockBlobBlockListOptions()
                ->withContentType('text/csv')
                ->withMetadata(['origin' => 'probe']),
        );

        azure_filesystem($service, azure_filesystem_options()->withCopyPartSize(5 * 1024 * 1024))->mv(
            path('azure-blob://mv_properties_source.csv'),
            path('azure-blob://mv_properties_target.csv'),
        );

        $properties = $service->getBlobProperties('mv_properties_target.csv');
        static::assertNotNull($properties);
        static::assertSame('text/csv', $properties->contentType());
        static::assertSame(['origin' => 'probe'], $properties->metadata());
    }

    public function test_not_removing_a_content_when_its_not_a_full_folder_path_pattern(): void
    {
        $fs = azure_filesystem($this->blobService('flow-php'));

        $resource1 = fopen(__DIR__ . '/Fixtures/orders.csv', 'rb');
        static::assertIsResource($resource1);
        $fs->writeTo(path('azure-blob://nested/orders/orders.txt'))->fromResource($resource1)->close();
        $resource2 = fopen(__DIR__ . '/Fixtures/orders.csv', 'rb');
        static::assertIsResource($resource2);
        $fs->writeTo(path('azure-blob://nested/orders/orders.csv'))->fromResource($resource2)->close();
        $resource3 = fopen(__DIR__ . '/Fixtures/orders.csv', 'rb');
        static::assertIsResource($resource3);
        $fs->writeTo(path('azure-blob://nested/orders/orders_01.csv'))->fromResource($resource3)->close();

        static::assertTrue($fs->status(path('azure-blob://nested/orders/orders.csv'))?->isFile());
        static::assertTrue($fs->status(path('azure-blob://nested/orders/orders_01.csv'))?->isFile());

        static::assertFalse($fs->rm(path('azure-blob://nested/orders/ord')));
    }

    public function test_removing_folder_without_recursion_refuses_non_empty_folder(): void
    {
        $fs = azure_filesystem($this->blobService('flow-php'));
        $fs->writeTo(path('azure-blob://folder/orders.csv'))->append('id')->close();

        try {
            $fs->rm(path('azure-blob://folder'), false);
            static::fail('Expected a non-empty folder to be refused');
        } catch (RuntimeException) {
        }

        static::assertTrue($fs->status(path('azure-blob://folder/orders.csv'))?->isFile());
    }

    public function test_removing_missing_folder_without_recursion(): void
    {
        static::assertFalse(azure_filesystem($this->blobService('flow-php'))->rm(path('azure-blob://missing'), false));
    }

    public function test_removing_folder(): void
    {
        $fs = azure_filesystem($this->blobService('flow-php'));

        $resource1 = fopen(__DIR__ . '/Fixtures/orders.csv', 'rb');
        static::assertIsResource($resource1);
        $fs->writeTo(path('azure-blob://orders.csv'))->fromResource($resource1)->close();
        $resource2 = fopen(__DIR__ . '/Fixtures/orders.csv', 'rb');
        static::assertIsResource($resource2);
        $fs->writeTo(path('azure-blob://nested/orders/orders.csv'))->fromResource($resource2)->close();
        $resource3 = fopen(__DIR__ . '/Fixtures/orders.csv', 'rb');
        static::assertIsResource($resource3);
        $fs->writeTo(path('azure-blob://nested/orders/orders_01.csv'))->fromResource($resource3)->close();

        static::assertTrue($fs->status(path('azure-blob://nested/orders/orders.csv'))?->isFile());
        static::assertTrue($fs->status(path('azure-blob://nested/orders/orders_01.csv'))?->isFile());

        $fs->rm(path('azure-blob://nested/orders'));

        static::assertTrue($fs->status(path('azure-blob://orders.csv'))?->isFile());
        static::assertNull($fs->status(path('azure-blob://nested/orders/orders.csv')));
        static::assertNull($fs->status(path('azure-blob://nested/orders/orders_01.csv')));
    }

    public function test_removing_folder_pattern(): void
    {
        $fs = azure_filesystem($this->blobService('flow-php'));

        $resource1 = fopen(__DIR__ . '/Fixtures/orders.csv', 'rb');
        static::assertIsResource($resource1);
        $fs->writeTo(path('azure-blob://nested/orders/orders.txt'))->fromResource($resource1)->close();
        $resource2 = fopen(__DIR__ . '/Fixtures/orders.csv', 'rb');
        static::assertIsResource($resource2);
        $fs->writeTo(path('azure-blob://nested/orders/orders.csv'))->fromResource($resource2)->close();
        $resource3 = fopen(__DIR__ . '/Fixtures/orders.csv', 'rb');
        static::assertIsResource($resource3);
        $fs->writeTo(path('azure-blob://nested/orders/orders_01.csv'))->fromResource($resource3)->close();

        static::assertTrue($fs->status(path('azure-blob://nested/orders/orders.csv'))?->isFile());
        static::assertTrue($fs->status(path('azure-blob://nested/orders/orders_01.csv'))?->isFile());

        $fs->rm(path('azure-blob://nested/orders/*.csv'));

        static::assertTrue($fs->status(path('azure-blob://nested/orders/orders.txt'))?->isFile());
        static::assertNull($fs->status(path('azure-blob://nested/orders/orders.csv')));
        static::assertNull($fs->status(path('azure-blob://nested/orders/orders_01.csv')));
    }

    public function test_rm_tmp_dir(): void
    {
        $fs = azure_filesystem($this->blobService('flow-php'));

        static::assertFalse($fs->rm($fs->getSystemTmpDir()));
    }

    public function test_tmp_dir(): void
    {
        $fs = azure_filesystem($this->blobService('flow-php'));

        static::assertSame('azure-blob://_$azure_flow_tmp$/', $fs->getSystemTmpDir()->uri());
    }

    public function test_tmp_dir_status(): void
    {
        $fs = azure_filesystem($this->blobService('flow-php'));

        static::assertTrue($fs->status($fs->getSystemTmpDir())?->isDirectory());
    }

    public function test_write_to_custom_tmp_dir(): void
    {
        $fs = azure_filesystem(
            $this->blobService('flow-php'),
            azure_filesystem_options()->withTmpDir(path('azure-blob://custom-tmp-dir/')),
        );

        $stream = $fs->writeTo($fs->getSystemTmpDir()->suffix('file.txt'));
        $stream->append('Hello, World!');
        $stream->close();

        static::assertTrue($fs->status(path('azure-blob://custom-tmp-dir/file.txt'))?->isFile());
        static::assertSame('Hello, World!', $fs->readFrom(path('azure-blob://custom-tmp-dir/file.txt'))->content());

        $fs->rm($fs->getSystemTmpDir()->suffix('file.txt'));
    }

    public function test_write_to_tmp_dir(): void
    {
        $fs = azure_filesystem($this->blobService('flow-php'));

        $stream = $fs->writeTo($fs->getSystemTmpDir()->suffix('file.txt'));
        $stream->append('Hello, World!');
        $stream->close();

        static::assertTrue($fs->status($fs->getSystemTmpDir()->suffix('file.txt'))?->isFile());
        static::assertSame('Hello, World!', $fs->readFrom($fs->getSystemTmpDir()->suffix('file.txt'))->content());

        $fs->rm($fs->getSystemTmpDir()->suffix('file.txt'));
    }

    public function test_write_to_tmp_dir_as_to_a_file(): void
    {
        $fs = azure_filesystem($this->blobService('flow-php'));

        $this->expectExceptionMessageIsOrContains('Cannot write to system tmp directory');

        $fs->writeTo($fs->getSystemTmpDir());
    }

    public function test_writing_to_azure_blob_storage(): void
    {
        $fs = azure_filesystem($this->blobService('flow-php'));

        $stream = $fs->writeTo(path('azure-blob://file.txt'));
        $stream->append('Hello, World!');
        $stream->close();

        $status = $fs->status(path('azure-blob://file.txt'));
        static::assertNotNull($status);
        static::assertTrue($status->isFile());
        static::assertFalse($status->isDirectory());
        static::assertSame('Hello, World!', $fs->readFrom(path('azure-blob://file.txt'))->content());

        $fs->rm(path('azure-blob://file.txt'));
    }

    public function test_writing_to_to_azure_from_resources(): void
    {
        $fs = azure_filesystem($this->blobService('flow-php'));

        $stream = $fs->writeTo(path('azure-blob://orders.csv'));
        $resource = fopen(__DIR__ . '/Fixtures/orders.csv', 'rb');
        static::assertIsResource($resource);
        $stream->fromResource($resource);
        $stream->close();

        $status = $fs->status(path('azure-blob://orders.csv'));
        static::assertNotNull($status);
        static::assertTrue($status->isFile());
        static::assertFalse($status->isDirectory());
        static::assertSame(
            file_get_contents(__DIR__ . '/Fixtures/orders.csv'),
            $fs->readFrom(path('azure-blob://orders.csv'))->content(),
        );

        $fs->rm(path('azure-blob://orders.csv'));
    }

    public function test_writing_to_to_azure_using_blocks(): void
    {
        $fs = azure_filesystem($this->blobService('flow-php'), new Options()->withBlockSize(1024));

        $stream = $fs->writeTo(path('azure-blob://block_blob.csv'));

        for ($i = 0; $i < 10; $i++) {
            $stream->append(str_repeat('a', 1024) . "\n");
        }

        $stream->close();

        $status = $fs->status(path('azure-blob://block_blob.csv'));
        static::assertNotNull($status);
        static::assertTrue($status->isFile());
        static::assertFalse($status->isDirectory());

        $fs->rm(path('azure-blob://block_blob.csv'));
    }

    /**
     * @param Closure(BlobServiceInterface, string): mixed $request
     */
    #[DataProvider('conditional_requests')]
    public function test_a_stale_etag_is_refused_with_412(Closure $request): void
    {
        $service = $this->blobService('flow-php');
        $stale = $service->putBlockBlob('source.txt', 'first', 5);
        $service->putBlockBlob('source.txt', 'other', 5);

        try {
            $request($service, $stale);
            static::fail('Expected the stale ETag to be refused');
        } catch (AzureException $e) {
            static::assertSame(412, $e->response->getStatusCode(), $e->getMessage());
        }
    }

    #[TestWith([1024])]
    #[TestWith([4])]
    public function test_chained_replaces(int $blockSize): void
    {
        $fs = azure_filesystem($this->blobService('flow-php'), azure_filesystem_options()->withBlockSize($blockSize));
        $path = path('azure-blob://replace.txt');
        $fs->writeTo($path)->append('first')->close();
        $source = $fs->readFrom($path);
        $second = $fs->replace($path, $source->version())->append($source->content() . ' second');
        $second->close();
        $third = $fs->replace($path, $second->version())->append('first second third');
        $third->close();

        static::assertSame('first second third', $fs->readFrom($path)->content());
        static::assertSame($third->version(), $fs->readFrom($path)->version());
    }

    #[TestWith([1024])]
    #[TestWith([4])]
    public function test_replace_of_a_stale_version_keeps_the_blob(int $blockSize): void
    {
        $fs = azure_filesystem($this->blobService('flow-php'), azure_filesystem_options()->withBlockSize($blockSize));
        $path = path('azure-blob://stale.txt');
        $fs->writeTo($path)->append('first')->close();
        $stream = $fs->replace($path, $fs->readFrom($path)->version())->append('mine too late');
        $fs->writeTo($path)->append('theirs')->close();

        try {
            $stream->close();
            static::fail('Expected the stale version to be refused');
        } catch (FileChangedException) {
        }

        static::assertSame('theirs', $fs->readFrom($path)->content());
    }

    #[TestWith([1024])]
    #[TestWith([4])]
    public function test_replace_of_a_removed_blob_does_not_create_it(int $blockSize): void
    {
        $fs = azure_filesystem($this->blobService('flow-php'), azure_filesystem_options()->withBlockSize($blockSize));
        $path = path('azure-blob://removed.txt');
        $fs->writeTo($path)->append('first')->close();
        $stream = $fs->replace($path, $fs->readFrom($path)->version())->append('mine too late');
        $fs->rm($path);

        try {
            $stream->close();
            static::fail('Expected the removed blob to be refused');
        } catch (FileChangedException) {
        }

        static::assertNull($fs->status($path));
    }
}
