<?php

declare(strict_types=1);

namespace Flow\Filesystem\Bridge\Azure\Tests\Unit;

use Flow\Azure\SDK\BlobService\BlockBlob\Block as AzureBlock;
use Flow\Azure\SDK\BlobService\BlockBlob\BlockList;
use Flow\Azure\SDK\BlobService\BlockBlob\BlockState;
use Flow\Azure\SDK\BlobService\PutBlockBlob\PutBlockBlobOptions;
use Flow\Azure\SDK\BlobService\PutBlockBlobBlock\PutBlockBlobBlockOptions;
use Flow\Azure\SDK\BlobService\PutBlockBlobBlockList\PutBlockBlobBlockListOptions;
use Flow\Azure\SDK\BlobServiceInterface;
use Flow\Azure\SDK\Exception\AzureException;
use Flow\ETL\Tests\FlowTestCase;
use Flow\Filesystem\Bridge\Azure\AzureBlobDestinationStream;
use Flow\Filesystem\Bridge\Azure\Tests\Double\InMemoryBlobService;
use Flow\Filesystem\Exception\FileChangedException;
use Flow\Filesystem\Exception\FileExistsException;
use Flow\Filesystem\Exception\RuntimeException;
use Flow\Filesystem\Stream\Block;
use Flow\Filesystem\Stream\Block\NativeLocalFileBlocksFactory;
use Flow\Filesystem\Stream\BlockFactory;
use Http\Discovery\Psr17FactoryDiscovery;
use PHPUnit\Framework\Attributes\TestWith;

use function bin2hex;
use function Flow\ETL\DSL\generate_random_string;
use function Flow\Filesystem\DSL\path;
use function glob;
use function random_bytes;
use function rmdir;
use function str_repeat;
use function strlen;

final class AzureBlobDestinationStreamTest extends FlowTestCase
{
    public function test_exclusive_stream_refused_with_one_block_removes_the_block_file(): void
    {
        $blocks = sys_get_temp_dir() . '/flow-azure-blocks-' . bin2hex(random_bytes(4));
        $stream = AzureBlobDestinationStream::openExclusive(
            $blobService = $this->createMock(BlobServiceInterface::class),
            path('azure-blob://file.txt'),
            new NativeLocalFileBlocksFactory($blocks),
            100,
        );
        $blobService
            ->expects(self::once())
            ->method('putBlockBlob')
            ->willThrowException(
                new AzureException(
                    'putBlockBlob',
                    Psr17FactoryDiscovery::findRequestFactory()->createRequest('PUT', 'http://azurite/file.txt'),
                    Psr17FactoryDiscovery::findResponseFactory()->createResponse(409),
                ),
            );
        $stream->append('secret');

        try {
            $stream->close();
            static::fail('Expected the existing blob to be refused');
        } catch (FileExistsException) {
        }

        $stream->close();

        static::assertSame([], glob($blocks . '/*'));

        rmdir($blocks);
    }

    public function test_exclusive_stream_with_many_blocks_commits_the_block_list_if_none_match(): void
    {
        $stream = AzureBlobDestinationStream::openExclusive(
            $blobService = $this->createMock(BlobServiceInterface::class),
            path('azure-blob://file.txt'),
            new NativeLocalFileBlocksFactory(),
            100,
        );
        $blobService
            ->expects(self::once())
            ->method('putBlockBlobBlockList')
            ->with(
                '/file.txt',
                static::isInstanceOf(BlockList::class),
                static::callback(
                    static fn(PutBlockBlobBlockListOptions $options): bool => (
                        $options->toHeaders()['If-None-Match'] === '*'
                    ),
                ),
            )
            ->willThrowException(
                new AzureException(
                    'putBlockBlobBlockList',
                    Psr17FactoryDiscovery::findRequestFactory()->createRequest('PUT', 'http://azurite/file.txt'),
                    Psr17FactoryDiscovery::findResponseFactory()->createResponse(409),
                ),
            );
        $stream->append(str_repeat('a', 250));

        $this->expectException(FileExistsException::class);

        $stream->close();
    }

    public function test_second_close_is_a_no_op(): void
    {
        $stream = AzureBlobDestinationStream::openBlank(
            $blobService = $this->createMock(BlobServiceInterface::class),
            path('azure-blob://file.txt'),
            new NativeLocalFileBlocksFactory(),
            100,
        );
        $blobService->expects(self::once())->method('putBlockBlob');
        $stream->append('a');

        $stream->close();
        $stream->close();
    }

    public function test_using_put_blob_with_content_when_data_is_larger_than_block_size(): void
    {
        $blockSize = 100;

        $blockFactory = $this->createStub(BlockFactory::class);
        $blockFactory
            ->method('create')
            ->willReturnCallback(
                static fn() => new Block(
                    $id = generate_random_string(),
                    $blockSize,
                    path(sys_get_temp_dir() . '/' . $id . '_block_01.txt'),
                ),
            );

        $stream = AzureBlobDestinationStream::openBlank(
            $blobService = $this->createMock(BlobServiceInterface::class),
            path('azure-blob://file.txt'),
            $blockFactory,
            $blockSize,
        );

        $blobService->expects(self::never())->method('putBlockBlob');

        $blobService
            ->expects(self::exactly(2))
            ->method('putBlockBlobBlock')
            ->with(
                '/file.txt',
                static::isString(),
                static::isResource(),
                static::isInt(),
                static::isInstanceOf(PutBlockBlobBlockOptions::class),
            );

        $blobService
            ->expects(self::once())
            ->method('putBlockBlobBlockList')
            ->with(
                '/file.txt',
                static::isInstanceOf(BlockList::class),
                static::isInstanceOf(PutBlockBlobBlockListOptions::class),
            );

        $stream->append(str_repeat('a', 150));

        $stream->close();
    }

    public function test_using_put_blob_with_content_when_data_is_smaller_than_block_size(): void
    {
        $blockSize = 100;
        $blockFactory = $this->createStub(BlockFactory::class);
        $blockFactory
            ->method('create')
            ->willReturnCallback(
                static fn() => new Block(
                    $id = generate_random_string(),
                    $blockSize,
                    path(sys_get_temp_dir() . '/' . $id . '_block_01.txt'),
                ),
            );
        $stream = AzureBlobDestinationStream::openBlank(
            $blobService = $this->createMock(BlobServiceInterface::class),
            path('azure-blob://file.txt'),
            $blockFactory,
            $blockSize,
        );

        $blobService
            ->expects(self::once())
            ->method('putBlockBlob')
            ->with(
                '/file.txt',
                static::isResource(),
                strlen('Hello, World!'),
                static::isInstanceOf(PutBlockBlobOptions::class),
            );

        $stream->append('Hello, World!');

        $stream->close();
    }

    public function test_append_refuses_a_blob_that_a_second_writer_changed_before_close(): void
    {
        $service = new InMemoryBlobService('first');
        $stream = AzureBlobDestinationStream::openAppend($service, path('azure-blob://f.txt'));
        $stream->append(' mine');
        $service->putBlockBlob('f.txt', 'theirs', 6);

        try {
            $stream->close();
            static::fail('Expected the changed blob to be refused');
        } catch (FileChangedException) {
        }

        static::assertSame('theirs', $service->blob('f.txt'));
    }

    public function test_append_refuses_a_missing_blob_that_appears_before_close(): void
    {
        $service = new InMemoryBlobService('');
        $service->changeBefore('putBlockBlob#1', 'new.txt', 'theirs');
        $stream = AzureBlobDestinationStream::openAppend($service, path('azure-blob://new.txt'));
        $stream->append(' mine');

        try {
            $stream->close();
            static::fail('Expected the blob that appeared to be refused');
        } catch (FileChangedException) {
        }

        static::assertSame('theirs', $service->blob('new.txt'));
    }

    public function test_append_to_an_unchanged_blob(): void
    {
        $service = new InMemoryBlobService('first');
        $stream = AzureBlobDestinationStream::openAppend($service, path('azure-blob://f.txt'));
        $stream->append(' second')->close();

        static::assertSame('first second', $service->blob('f.txt'));
    }

    public function test_append_to_a_blob_without_an_etag_sends_no_condition(): void
    {
        $service = new InMemoryBlobService('first', withEtags: false);
        $stream = AzureBlobDestinationStream::openAppend($service, path('azure-blob://f.txt'));
        $stream->append(' mine');
        $service->putBlockBlob('f.txt', 'theirs', 6);

        try {
            $stream->close();
            static::fail('Expected the discarded blocks to be refused');
        } catch (AzureException $e) {
            static::assertSame(400, $e->response->getStatusCode());
        }

        static::assertSame('theirs', $service->blob('f.txt'));
    }

    #[TestWith([''])]
    #[TestWith(['mine'])]
    #[TestWith(['mine in many blocks'])]
    public function test_replace_commits_the_expected_version_and_knows_its_own(string $content): void
    {
        $service = new InMemoryBlobService('first');
        $stream = AzureBlobDestinationStream::openReplacing(
            $service,
            path('azure-blob://f.txt'),
            '"1"',
            new NativeLocalFileBlocksFactory(),
            5,
        );
        $stream->append($content)->close();

        static::assertSame($content, $service->blob('f.txt'));
        static::assertSame('"2"', $stream->version());
    }

    #[TestWith([''])]
    #[TestWith(['mine'])]
    #[TestWith(['mine in many blocks'])]
    public function test_replace_refuses_a_stale_version(string $content): void
    {
        $service = new InMemoryBlobService('first');
        $service->putBlockBlob('f.txt', 'theirs', 6);
        $stream = AzureBlobDestinationStream::openReplacing(
            $service,
            path('azure-blob://f.txt'),
            '"1"',
            new NativeLocalFileBlocksFactory(),
            5,
        );
        $stream->append($content);

        try {
            $stream->close();
            static::fail('Expected the stale version to be refused');
        } catch (FileChangedException) {
        }

        $stream->close();

        static::assertSame('theirs', $service->blob('f.txt'));

        $this->expectException(RuntimeException::class);
        $this->expectExceptionMessageIsOrContains('has no version before a successful close()');

        $stream->version();
    }

    public function test_a_412_of_an_unconditional_write_stays_an_azure_exception(): void
    {
        $service = new InMemoryBlobService('first');
        $service->failOn('putBlockBlob#1', 412);

        $this->expectException(AzureException::class);

        AzureBlobDestinationStream::openBlank($service, path('azure-blob://f.txt'))->close();
    }

    public function test_a_409_of_a_replace_stays_an_azure_exception(): void
    {
        $service = new InMemoryBlobService('first');
        $service->failOn('putBlockBlob#1', 409);

        $this->expectException(AzureException::class);

        AzureBlobDestinationStream::openReplacing($service, path('azure-blob://f.txt'), '"1"')->close();
    }

    /**
     * @param int<1, max> $size
     */
    #[TestWith([99])]
    #[TestWith([100])]
    #[TestWith([101])]
    #[TestWith([200])]
    public function test_every_size_around_a_block_is_stored_whole(int $size): void
    {
        $content = str_repeat('a', $size);
        $service = new InMemoryBlobService('first');
        $blocks = new NativeLocalFileBlocksFactory();

        AzureBlobDestinationStream::openBlank($service, path('azure-blob://blank.txt'), $blocks, 100)
            ->append($content)
            ->close();
        AzureBlobDestinationStream::openReplacing($service, path('azure-blob://f.txt'), '"1"', $blocks, 100)
            ->append($content)
            ->close();
        $service->putBlockBlob('append.txt', 'a', 1);
        AzureBlobDestinationStream::openAppend($service, path('azure-blob://append.txt'), $blocks, 100)
            ->append(str_repeat('a', $size - 1))
            ->close();

        static::assertSame([$content, $content, $content], [
            $service->blob('blank.txt'),
            $service->blob('f.txt'),
            $service->blob('append.txt'),
        ]);
    }

    public function test_an_abandoned_stream_leaves_no_block_file_and_commits_nothing(): void
    {
        $blocks = sys_get_temp_dir() . '/flow-azure-blocks-' . bin2hex(random_bytes(4));
        $service = new InMemoryBlobService('first');
        $stream = AzureBlobDestinationStream::openReplacing(
            $service,
            path('azure-blob://f.txt'),
            '"1"',
            new NativeLocalFileBlocksFactory($blocks),
            100,
        );
        $stream->append(str_repeat('a', 250));

        static::assertCount(1, (array) glob($blocks . '/*'));

        unset($stream);

        static::assertSame([], glob($blocks . '/*'));
        static::assertSame('first', $service->blob('f.txt'));

        rmdir($blocks);
    }

    /**
     * @param int<0, max> $size
     */
    #[TestWith([0])]
    #[TestWith([10])]
    #[TestWith([99])]
    #[TestWith([100])]
    #[TestWith([101])]
    #[TestWith([200])]
    public function test_append_to_a_blob_with_committed_blocks_keeps_its_content(int $size): void
    {
        $service = new InMemoryBlobService('');
        $blocks = new NativeLocalFileBlocksFactory();
        AzureBlobDestinationStream::openBlank($service, path('azure-blob://f.txt'), $blocks, 100)
            ->append(str_repeat('a', 250))
            ->close();

        AzureBlobDestinationStream::openAppend($service, path('azure-blob://f.txt'), $blocks, 100)
            ->append(str_repeat('b', $size))
            ->close();

        static::assertSame(str_repeat('a', 250) . str_repeat('b', $size), $service->blob('f.txt'));
    }

    public function test_append_without_data_keeps_the_blob(): void
    {
        $service = new InMemoryBlobService('first');
        $blocks = new NativeLocalFileBlocksFactory();
        AzureBlobDestinationStream::openBlank($service, path('azure-blob://blocks.txt'), $blocks, 100)
            ->append(str_repeat('a', 250))
            ->close();

        AzureBlobDestinationStream::openAppend($service, path('azure-blob://f.txt'), $blocks, 100)->close();
        AzureBlobDestinationStream::openAppend($service, path('azure-blob://blocks.txt'), $blocks, 100)->close();

        static::assertSame('first', $service->blob('f.txt'));
        static::assertSame(str_repeat('a', 250), $service->blob('blocks.txt'));
    }

    public function test_create_of_an_empty_file_sends_its_condition(): void
    {
        $service = new InMemoryBlobService('first');
        AzureBlobDestinationStream::openExclusive($service, path('azure-blob://new.txt'))->close();

        static::assertSame('', $service->blob('new.txt'));

        $this->expectException(FileExistsException::class);

        AzureBlobDestinationStream::openExclusive($service, path('azure-blob://f.txt'))->close();
    }

    /**
     * @param int<0, max> $size
     */
    #[TestWith([0])]
    #[TestWith([10])]
    #[TestWith([100])]
    #[TestWith([250])]
    public function test_append_to_a_missing_blob_creates_it(int $size): void
    {
        $service = new InMemoryBlobService('first');

        AzureBlobDestinationStream::openAppend(
            $service,
            path('azure-blob://new.txt'),
            new NativeLocalFileBlocksFactory(),
            100,
        )
            ->append(str_repeat('a', $size))
            ->close();

        static::assertSame(str_repeat('a', $size), $service->blob('new.txt'));
    }

    #[TestWith(['', ''])]
    #[TestWith(['old', ''])]
    #[TestWith(['old', 'new'])]
    public function test_append_to_a_blob_without_a_block_list_keeps_its_properties(string $old, string $new): void
    {
        $service = new InMemoryBlobService('first');
        $service->putBlockBlob(
            'f.txt',
            $old,
            strlen($old),
            new PutBlockBlobOptions()
                ->withContentType('text/csv')
                ->withContentEncoding('gzip')
                ->withContentLanguage('pl')
                ->withCacheControl('no-cache')
                ->withContentDisposition('attachment')
                ->withMetadata(['origin' => 'probe']),
        );

        AzureBlobDestinationStream::openAppend($service, path('azure-blob://f.txt'))->append($new)->close();

        $properties = $service->getBlobProperties('f.txt');
        static::assertNotNull($properties);
        static::assertSame($old . $new, $service->blob('f.txt'));
        static::assertSame('text/csv', $properties->contentType());
        static::assertSame('gzip', $properties->contentEncoding());
        static::assertSame('pl', $properties->contentLanguage());
        static::assertSame('no-cache', $properties->cacheControl());
        static::assertSame('attachment', $properties->contentDisposition());
        static::assertSame(['origin' => 'probe'], $properties->metadata());
    }

    #[TestWith([''])]
    #[TestWith(['new'])]
    public function test_append_to_a_blob_with_a_block_list_keeps_its_properties(string $new): void
    {
        $service = new InMemoryBlobService('first');
        $service->putBlockBlobBlock('f.txt', 'block-1', 'old', 3);
        $service->putBlockBlobBlockList(
            'f.txt',
            new BlockList(new AzureBlock('block-1', BlockState::UNCOMMITTED)),
            new PutBlockBlobBlockListOptions()
                ->withContentType('text/csv')
                ->withContentEncoding('gzip')
                ->withContentLanguage('pl')
                ->withCacheControl('no-cache')
                ->withContentDisposition('attachment')
                ->withMetadata(['origin' => 'probe']),
        );

        AzureBlobDestinationStream::openAppend($service, path('azure-blob://f.txt'))->append($new)->close();

        $properties = $service->getBlobProperties('f.txt');
        static::assertNotNull($properties);
        static::assertSame('old' . $new, $service->blob('f.txt'));
        static::assertSame('text/csv', $properties->contentType());
        static::assertSame('gzip', $properties->contentEncoding());
        static::assertSame('pl', $properties->contentLanguage());
        static::assertSame('no-cache', $properties->cacheControl());
        static::assertSame('attachment', $properties->contentDisposition());
        static::assertSame(['origin' => 'probe'], $properties->metadata());
    }

    /**
     * @param int<0, max> $size
     */
    #[TestWith([0])]
    #[TestWith([10])]
    #[TestWith([250])]
    public function test_other_streams_send_no_properties(int $size): void
    {
        $service = new InMemoryBlobService('first');
        $version = $service->putBlockBlob('replaced.txt', 'old', 3, new PutBlockBlobOptions()
            ->withContentType('text/csv')
            ->withMetadata(['origin' => 'probe']));
        $blocks = new NativeLocalFileBlocksFactory();

        foreach ([
            AzureBlobDestinationStream::openBlank($service, path('azure-blob://f.txt'), $blocks, 100),
            AzureBlobDestinationStream::openExclusive($service, path('azure-blob://exclusive.txt'), $blocks, 100),
            AzureBlobDestinationStream::openAppend($service, path('azure-blob://missing.txt'), $blocks, 100),
            AzureBlobDestinationStream::openReplacing(
                $service,
                path('azure-blob://replaced.txt'),
                $version,
                $blocks,
                100,
            ),
        ] as $stream) {
            $stream->append(str_repeat('a', $size))->close();

            $properties = $service->getBlobProperties($stream->path()->path());
            static::assertNotNull($properties);
            static::assertNull($properties->contentType());
            static::assertSame([], $properties->metadata());
        }
    }

    #[TestWith(['theirs'])]
    #[TestWith([null])]
    public function test_append_refuses_a_blob_that_changes_before_its_content_is_copied(?string $content): void
    {
        $service = new InMemoryBlobService('mine')->changeBefore('putBlockBlobBlockFromBlob#1', 'f.txt', $content);

        try {
            AzureBlobDestinationStream::openAppend($service, path('azure-blob://f.txt'));
            static::fail('Expected the changed blob to be refused');
        } catch (FileChangedException $e) {
            static::assertSame('File changed since it was read: azure-blob://f.txt', $e->getMessage());
        }

        static::assertSame($content, $service->blob('f.txt'));
    }

    public function test_append_rethrows_a_failed_copy_of_the_content(): void
    {
        $this->expectException(AzureException::class);

        AzureBlobDestinationStream::openAppend(
            new InMemoryBlobService('mine')->failOn('putBlockBlobBlockFromBlob#1', 500),
            path('azure-blob://f.txt'),
        );
    }

    public function test_append_copies_a_blob_above_the_block_size_limit_in_ranges(): void
    {
        $service = new InMemoryBlobService('mine', reportedSize: (4000 * 1024 * 1024) + 1)->failOn(
            'putBlockBlobBlockFromBlob#3',
            500,
        );

        AzureBlobDestinationStream::openAppend($service, path('azure-blob://f.txt'))->close();

        static::assertSame('mine', $service->blob('f.txt'));
        static::assertCount(2, $service->getBlockBlobBlockList('f.txt')->all());
    }

    public function test_append_does_not_download_the_blob(): void
    {
        $service = new InMemoryBlobService('old', maxReads: 0);

        AzureBlobDestinationStream::openAppend($service, path('azure-blob://f.txt'))->append('new')->close();

        static::assertSame('oldnew', $service->blob('f.txt'));
    }

    public function test_copy_refuses_a_source_that_is_no_longer_the_version_of_its_properties(): void
    {
        $service = new InMemoryBlobService('mine');
        $properties = $service->getBlobProperties('f.txt');
        static::assertNotNull($properties);
        $service->putBlockBlob('f.txt', 'theirs', 6);

        $this->expectException(FileChangedException::class);
        $this->expectExceptionMessageIsOrContains('File changed since it was read: azure-blob://f.txt');

        AzureBlobDestinationStream::openCopy(
            $service,
            path('azure-blob://f.txt'),
            $properties,
            path('azure-blob://copy.txt'),
            100,
        );
    }
}
