<?php

declare(strict_types=1);

namespace Flow\Azure\SDK;

use Flow\Azure\SDK\BlobService\BlockBlob\BlockList;
use Flow\Azure\SDK\BlobService\CopyBlob\CopyBlobOptions;
use Flow\Azure\SDK\BlobService\CreateContainer\CreateContainerOptions;
use Flow\Azure\SDK\BlobService\DeleteBlob\DeleteBlobOptions;
use Flow\Azure\SDK\BlobService\DeleteBlobs\DeleteBlobsOptions;
use Flow\Azure\SDK\BlobService\DeleteContainer\DeleteContainerOptions;
use Flow\Azure\SDK\BlobService\GetBlob\BlobContent;
use Flow\Azure\SDK\BlobService\GetBlob\GetBlobOptions;
use Flow\Azure\SDK\BlobService\GetBlobProperties\BlobProperties;
use Flow\Azure\SDK\BlobService\GetBlobProperties\GetBlobPropertiesOptions;
use Flow\Azure\SDK\BlobService\GetBlockBlobBlockList\GetBlockBlobBlockListOptions;
use Flow\Azure\SDK\BlobService\GetContainerProperties\ContainerProperties;
use Flow\Azure\SDK\BlobService\GetContainerProperties\GetContainerPropertiesOptions;
use Flow\Azure\SDK\BlobService\ListBlobs\Blob;
use Flow\Azure\SDK\BlobService\ListBlobs\ListBlobOptions;
use Flow\Azure\SDK\BlobService\PutBlockBlob\PutBlockBlobOptions;
use Flow\Azure\SDK\BlobService\PutBlockBlobBlock\PutBlockBlobBlockOptions;
use Flow\Azure\SDK\BlobService\PutBlockBlobBlockList\PutBlockBlobBlockListOptions;
use Flow\Azure\SDK\BlobService\PutBlockBlobBlockList\SimpleXMLSerializer;
use Flow\Azure\SDK\Exception\AzureException;
use Flow\Azure\SDK\Exception\InvalidArgumentException;
use Generator;
use Psr\Http\Client\ClientExceptionInterface;

interface BlobServiceInterface
{
    /**
     * @return non-empty-string the ETag of the target
     */
    public function copyBlob(
        string $fromBlob,
        string $toBlob,
        CopyBlobOptions $options = new CopyBlobOptions(),
    ): string;

    public function deleteBlob(string $blob, DeleteBlobOptions $options = new DeleteBlobOptions()): void;

    /**
     * @param list<string> $blobs at most 256, all in the configured container
     *
     * @throws AzureException
     * @throws ClientExceptionInterface
     * @throws InvalidArgumentException
     */
    public function deleteBlobs(array $blobs, DeleteBlobsOptions $options = new DeleteBlobsOptions()): void;

    public function deleteContainer(DeleteContainerOptions $options = new DeleteContainerOptions()): void;

    public function getBlob(string $blob, GetBlobOptions $options = new GetBlobOptions()): BlobContent;

    public function getBlobProperties(
        string $blob,
        GetBlobPropertiesOptions $options = new GetBlobPropertiesOptions(),
    ): ?BlobProperties;

    public function getBlockBlobBlockList(
        string $blob,
        GetBlockBlobBlockListOptions $options = new GetBlockBlobBlockListOptions(),
    ): BlockList;

    public function getContainerProperties(
        GetContainerPropertiesOptions $options = new GetContainerPropertiesOptions(),
    ): ?ContainerProperties;

    /**
     * @return \Generator<int, Blob>
     */
    public function listBlobs(ListBlobOptions $options = new ListBlobOptions()): Generator;

    /**
     * @param null|resource|string $content
     *
     * @return non-empty-string the ETag of the blob
     */
    public function putBlockBlob(
        string $path,
        $content = null,
        ?int $size = null,
        PutBlockBlobOptions $options = new PutBlockBlobOptions(),
    ): string;

    /**
     * @param resource|string $content
     */
    public function putBlockBlobBlock(
        string $path,
        string $blockId,
        $content,
        int $size,
        PutBlockBlobBlockOptions $options = new PutBlockBlobBlockOptions(),
    ): void;

    public function putBlockBlobBlockFromBlob(
        string $path,
        string $blockId,
        string $sourceBlob,
        int $first,
        int $last,
        PutBlockBlobBlockOptions $options = new PutBlockBlobBlockOptions(),
    ): void;

    /**
     * @return non-empty-string the ETag of the blob
     */
    public function putBlockBlobBlockList(
        string $path,
        BlockList $blockList,
        PutBlockBlobBlockListOptions $options = new PutBlockBlobBlockListOptions(),
        Serializer $serializer = new SimpleXMLSerializer(),
    ): string;

    public function putContainer(CreateContainerOptions $options = new CreateContainerOptions()): void;
}
