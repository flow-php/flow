<?php

declare(strict_types=1);

namespace Flow\Filesystem\Bridge\Azure\Tests\Integration;

use Flow\Azure\SDK\BlobService\BlockBlob\Block;
use Flow\Azure\SDK\BlobService\BlockBlob\BlockList;
use Flow\Azure\SDK\BlobService\BlockBlob\BlockState;
use Flow\Azure\SDK\BlobService\PutBlockBlob\PutBlockBlobOptions;
use Flow\Azure\SDK\BlobService\PutBlockBlobBlockList\PutBlockBlobBlockListOptions;
use Flow\Filesystem\Bridge\Azure\Options;
use Flow\Filesystem\Exception\FileChangedException;
use PHPUnit\Framework\Attributes\TestWith;

use function bin2hex;
use function file_get_contents;
use function Flow\Filesystem\Bridge\Azure\DSL\azure_filesystem;
use function Flow\Filesystem\DSL\path;
use function Flow\Types\DSL\type_string;
use function fopen;
use function gzencode;
use function random_bytes;
use function str_repeat;
use function strlen;

final class AzureBlobDestinationStreamTest extends AzureBlobServiceTestCase
{
    public function test_closing_empty_stream(): void
    {
        $fs = azure_filesystem($this->blobService('flow-php'));
        $stream = $fs->writeTo(path('azure-blob://file.txt'));
        static::assertTrue($stream->isOpen());
        $stream->close();
        static::assertFalse($stream->isOpen());
    }

    public function test_writing_content_bigger_than_block_size_to_azure(): void
    {
        $fs = azure_filesystem($this->blobService('flow-php'), new Options()->withBlockSize(100));

        $stream = $fs->writeTo(path('azure-blob://file.txt'));
        $stream->append($content = str_repeat('a', 200));
        $stream->close();

        $status = $fs->status(path('azure-blob://file.txt'));
        static::assertNotNull($status);
        static::assertTrue($status->isFile());
        static::assertFalse($status->isDirectory());
        static::assertSame($content, $fs->readFrom(path('azure-blob://file.txt'))->content());

        $fs->rm(path('azure-blob://file.txt'));
    }

    public function test_writing_content_bigger_than_block_size_is_invisible_until_close(): void
    {
        $blocks = path('azure-blob://blocks-' . bin2hex(random_bytes(4)) . '.txt');
        $fs = azure_filesystem($this->blobService('flow-php'), new Options()->withBlockSize(100));

        $stream = $fs->writeTo($blocks);
        $stream->append($content = str_repeat('a', 250));

        static::assertNull($fs->status($blocks));

        $stream->close();

        static::assertSame($content, $fs->readFrom($blocks)->content());
    }

    public function test_writing_content_from_resource(): void
    {
        $fs = azure_filesystem($this->blobService('flow-php'));

        $stream = $fs->writeTo(path('azure-blob://orders.csv'));
        $resource = fopen(__DIR__ . '/Fixtures/orders.csv', 'rb');
        static::assertNotFalse($resource);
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

    public function test_writing_content_smaller_than_block_size_to_azure(): void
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

    /**
     * @param int<1, max> $size
     */
    #[TestWith([99])]
    #[TestWith([100])]
    #[TestWith([101])]
    #[TestWith([200])]
    public function test_every_size_around_a_block_is_stored_whole(int $size): void
    {
        $fs = azure_filesystem($this->blobService('flow-php'), new Options()->withBlockSize(100));
        $path = path('azure-blob://around.txt');

        $fs
            ->writeTo($path)
            ->append($content = str_repeat('a', $size))
            ->close();

        static::assertSame($content, $fs->readFrom($path)->content());

        $fs
            ->replace($path, $fs->readFrom($path)->version())
            ->append($content = str_repeat('b', $size))
            ->close();

        static::assertSame($content, $fs->readFrom($path)->content());
    }

    /**
     * @param int<0, max> $size
     */
    #[TestWith([0])]
    #[TestWith([10])]
    #[TestWith([100])]
    #[TestWith([150])]
    public function test_append_to_a_blob_with_committed_blocks_keeps_its_content(int $size): void
    {
        $fs = azure_filesystem($this->blobService('flow-php'), new Options()->withBlockSize(100));
        $path = path('azure-blob://append.txt');
        $fs->writeTo($path)->append(str_repeat('a', 250))->close();

        $fs->appendTo($path)->append(str_repeat('b', $size))->close();

        static::assertSame(str_repeat('a', 250) . str_repeat('b', $size), $fs->readFrom($path)->content());
    }

    /**
     * @param int<0, max> $size
     */
    #[TestWith([0])]
    #[TestWith([10])]
    #[TestWith([250])]
    public function test_append_to_a_missing_blob_creates_it(int $size): void
    {
        $fs = azure_filesystem($this->blobService('flow-php'), new Options()->withBlockSize(100));
        $path = path('azure-blob://new-' . bin2hex(random_bytes(4)) . '.txt');

        $fs->appendTo($path)->append(str_repeat('a', $size))->close();

        static::assertSame(str_repeat('a', $size), $fs->readFrom($path)->content());
    }

    #[TestWith([false, ''])]
    #[TestWith([false, 'new'])]
    #[TestWith([true, ''])]
    #[TestWith([true, 'new'])]
    public function test_append_keeps_the_properties_of_the_blob(bool $blockList, string $new): void
    {
        $service = $this->blobService('flow-php');
        $name = 'properties-' . bin2hex(random_bytes(4)) . '.gz';
        $old = type_string()->assert(gzencode('old'));

        if ($blockList) {
            $service->putBlockBlobBlock($name, $blockId = bin2hex('block-01'), $old, strlen($old));
            $service->putBlockBlobBlockList(
                $name,
                new BlockList(new Block($blockId, BlockState::UNCOMMITTED)),
                new PutBlockBlobBlockListOptions()
                    ->withContentType('text/csv')
                    ->withContentEncoding('gzip')
                    ->withContentLanguage('pl')
                    ->withCacheControl('no-cache')
                    ->withContentDisposition('attachment')
                    ->withMetadata(['origin' => 'probe']),
            );
        } else {
            $service->putBlockBlob(
                $name,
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
        }

        azure_filesystem($service)
            ->appendTo(path('azure-blob://' . $name))
            ->append($new)
            ->close();

        $properties = $service->getBlobProperties($name);
        static::assertNotNull($properties);
        static::assertSame(strlen($old . $new), $properties->size());
        static::assertSame('text/csv', $properties->contentType());
        static::assertSame('gzip', $properties->contentEncoding());
        static::assertSame('pl', $properties->contentLanguage());
        static::assertSame('no-cache', $properties->cacheControl());
        static::assertSame('attachment', $properties->contentDisposition());
        static::assertSame(['origin' => 'probe'], $properties->metadata());
    }

    #[TestWith([''])]
    #[TestWith(['mine'])]
    public function test_append_refuses_a_blob_that_changed_after_its_content_was_copied(string $mine): void
    {
        $service = $this->blobService('flow-php');
        $name = 'append-race-' . bin2hex(random_bytes(4)) . '.txt';
        $service->putBlockBlob($name, 'old', 3);
        $stream = azure_filesystem($service)->appendTo(path('azure-blob://' . $name));
        $service->putBlockBlob($name, 'theirs', 6);

        try {
            $stream->append($mine)->close();
            static::fail('Expected the changed blob to be refused');
        } catch (FileChangedException) {
        }

        static::assertSame('theirs', $service->getBlob($name)->content());
    }

    public function test_append_of_nothing_to_an_empty_blob_keeps_it_empty_with_its_properties(): void
    {
        $service = $this->blobService('flow-php');
        $name = 'empty-' . bin2hex(random_bytes(4)) . '.csv';
        $service->putBlockBlob($name, options: new PutBlockBlobOptions()
            ->withContentType('text/csv')
            ->withMetadata(['origin' => 'probe']));

        azure_filesystem($service)->appendTo(path('azure-blob://' . $name))->close();

        $properties = $service->getBlobProperties($name);
        static::assertNotNull($properties);
        static::assertSame(0, $properties->size());
        static::assertSame('text/csv', $properties->contentType());
        static::assertSame(['origin' => 'probe'], $properties->metadata());
    }
}
