<?php

declare(strict_types=1);

namespace Flow\Filesystem\Bridge\Azure;

use Flow\Azure\SDK\BlobService\BlockBlob\Block;
use Flow\Azure\SDK\BlobService\BlockBlob\BlockList;
use Flow\Azure\SDK\BlobService\BlockBlob\BlockState;
use Flow\Azure\SDK\BlobService\GetBlobProperties\BlobProperties;
use Flow\Azure\SDK\BlobService\PutBlockBlob\PutBlockBlobOptions;
use Flow\Azure\SDK\BlobService\PutBlockBlobBlock\PutBlockBlobBlockOptions;
use Flow\Azure\SDK\BlobService\PutBlockBlobBlockList\PutBlockBlobBlockListOptions;
use Flow\Azure\SDK\BlobServiceInterface;
use Flow\Azure\SDK\Exception\AzureException;
use Flow\Filesystem\Bridge\Azure\AzureBlobDestinationStream\AzureBlobBlockLifecycle;
use Flow\Filesystem\DestinationStream;
use Flow\Filesystem\Exception\FileChangedException;
use Flow\Filesystem\Exception\FileExistsException;
use Flow\Filesystem\Exception\InvalidArgumentException;
use Flow\Filesystem\Exception\RuntimeException;
use Flow\Filesystem\Path;
use Flow\Filesystem\Stream\Block\NativeLocalFileBlocksFactory;
use Flow\Filesystem\Stream\BlockFactory;
use Flow\Filesystem\Stream\Blocks;

use function bin2hex;
use function ceil;
use function fclose;
use function fopen;
use function gettype;
use function is_resource;
use function max;
use function min;
use function random_bytes;
use function rewind;
use function stream_get_meta_data;
use function unlink;

final class AzureBlobDestinationStream implements DestinationStream
{
    private const int AZURE_MAX_BLOCK_SIZE = 4000 * 1024 * 1024;

    private const int AZURE_MAX_BLOCKS = 50_000;

    private bool $closed = false;

    private bool $exclusive = false;

    private ?string $ifMatch = null;

    private ?string $ifNoneMatch = null;

    private ?BlobProperties $properties = null;

    /**
     * @var null|non-empty-string
     */
    private ?string $version = null;

    public function __construct(
        private readonly BlobServiceInterface $blobService,
        private readonly Path $path,
        private readonly Blocks $blocks,
        private readonly BlockList $blockList,
    ) {}

    /**
     * @param int<1, max> $blockSize
     *
     * @throws FileChangedException when the blob changes while its content is copied
     */
    public static function openAppend(
        BlobServiceInterface $blobService,
        Path $path,
        BlockFactory $blockFactory = new NativeLocalFileBlocksFactory(),
        int $blockSize = 1024 * 1024 * 4,
    ): self {
        $properties = $blobService->getBlobProperties($path->path());

        if ($properties === null) {
            $stream = self::openBlank($blobService, $path, $blockFactory, $blockSize);
            $stream->ifNoneMatch = '*';

            return $stream;
        }

        $blockList = $blobService->getBlockBlobBlockList($path->path());

        if ($blockList->all() === []) {
            $stream = self::openCopy(
                $blobService,
                $path,
                $properties,
                $path,
                self::AZURE_MAX_BLOCK_SIZE,
                $blockFactory,
                $blockSize,
            );
        } else {
            $stream = new self(
                $blobService,
                $path,
                new Blocks($blockSize, $blockFactory, new AzureBlobBlockLifecycle($blobService, $path, $blockList)),
                $blockList,
            );
            $stream->properties = $properties;
        }

        $stream->ifMatch = $properties->etag();

        return $stream;
    }

    /**
     * @param int<1, max> $blockSize
     */
    public static function openBlank(
        BlobServiceInterface $blobService,
        Path $path,
        BlockFactory $blockFactory = new NativeLocalFileBlocksFactory(),
        int $blockSize = 1024 * 1024 * 4,
    ): self {
        return new self(
            $blobService,
            $path,
            new Blocks(
                $blockSize,
                $blockFactory,
                new AzureBlobBlockLifecycle($blobService, $path, $blockList = new BlockList()),
            ),
            $blockList,
        );
    }

    /**
     * @param int<1, max> $blockSize
     *
     * @throws FileChangedException when the source is no longer the version of its properties
     */
    public static function openCopy(
        BlobServiceInterface $blobService,
        Path $source,
        BlobProperties $sourceProperties,
        Path $target,
        int $copyPartSize,
        BlockFactory $blockFactory = new NativeLocalFileBlocksFactory(),
        int $blockSize = 1024 * 1024 * 4,
    ): self {
        $stream = self::openBlank($blobService, $target, $blockFactory, $blockSize);
        $stream->properties = $sourceProperties;

        $etag = $sourceProperties->etag();
        $size = $sourceProperties->size();
        $partSize = min(max($copyPartSize, (int) ceil($size / self::AZURE_MAX_BLOCKS)), self::AZURE_MAX_BLOCK_SIZE);
        $sourceOptions = new PutBlockBlobBlockOptions();

        if ($etag !== null) {
            $sourceOptions->withSourceIfMatch($etag);
        }

        try {
            for ($first = 0; $first < $size; $first += $partSize) {
                $blockId = bin2hex(random_bytes(16));
                $blobService->putBlockBlobBlockFromBlob(
                    $target->path(),
                    $blockId,
                    $source->path(),
                    $first,
                    min($first + $partSize, $size) - 1,
                    $sourceOptions,
                );
                $stream->blockList->append(new Block($blockId, BlockState::UNCOMMITTED));
            }
        } catch (AzureException $e) {
            $changed =
                $e->response->getStatusCode() === 412
                || $e->response->getStatusCode() === 404
                && $e->response->getHeaderLine('x-ms-error-code') === 'BlobNotFound';

            throw $etag !== null && $changed
                ? new FileChangedException('File changed since it was read: ' . $source->uri(), previous: $e)
                : $e;
        }

        return $stream;
    }

    /**
     * @param int<1, max> $blockSize
     */
    public static function openExclusive(
        BlobServiceInterface $blobService,
        Path $path,
        BlockFactory $blockFactory = new NativeLocalFileBlocksFactory(),
        int $blockSize = 1024 * 1024 * 4,
    ): self {
        $stream = self::openBlank($blobService, $path, $blockFactory, $blockSize);
        $stream->ifNoneMatch = '*';
        $stream->exclusive = true;

        return $stream;
    }

    /**
     * @param int<1, max> $blockSize
     */
    public static function openReplacing(
        BlobServiceInterface $blobService,
        Path $path,
        string $version,
        BlockFactory $blockFactory = new NativeLocalFileBlocksFactory(),
        int $blockSize = 1024 * 1024 * 4,
    ): self {
        $stream = self::openBlank($blobService, $path, $blockFactory, $blockSize);
        $stream->ifMatch = $version;

        return $stream;
    }

    public function append(string $data): self
    {
        $this->blocks->append($data);

        return $this;
    }

    /**
     * @throws FileChangedException when the blob is no longer the version that the stream replaces or appends to
     * @throws FileExistsException when the stream is exclusive and the blob exists
     */
    public function close(): void
    {
        if ($this->closed) {
            return;
        }

        $putOptions = new PutBlockBlobOptions();
        $blockListOptions = new PutBlockBlobBlockListOptions();

        if ($this->ifMatch !== null) {
            $putOptions->withIfMatch($this->ifMatch);
            $blockListOptions->withIfMatch($this->ifMatch);
        }

        if ($this->ifNoneMatch !== null) {
            $putOptions->withIfNoneMatch($this->ifNoneMatch);
            $blockListOptions->withIfNoneMatch($this->ifNoneMatch);
        }

        if ($this->properties !== null) {
            $blockListOptions
                ->withContentType($this->properties->contentType())
                ->withContentEncoding($this->properties->contentEncoding())
                ->withContentLanguage($this->properties->contentLanguage())
                ->withCacheControl($this->properties->cacheControl())
                ->withContentDisposition($this->properties->contentDisposition())
                ->withMetadata($this->properties->metadata());
        }

        try {
            $block = $this->blocks->block();

            if ($this->properties !== null || $this->blockList->all() !== []) {
                $this->blocks->done();
                $this->version = $this->blobService->putBlockBlobBlockList(
                    $this->path->path(),
                    $this->blockList,
                    $blockListOptions,
                );
            } elseif ($this->blocks->size() === 0) {
                $this->version = $this->blobService->putBlockBlob($this->path->path(), options: $putOptions);
            } else {
                $handle = fopen($block->path()->path(), 'rb');

                if ($handle === false) {
                    throw new RuntimeException('Cannot open block file for reading');
                }

                try {
                    $this->version = $this->blobService->putBlockBlob(
                        $this->path->path(),
                        $handle,
                        $block->size(),
                        $putOptions,
                    );
                } finally {
                    fclose($handle);
                    unlink($block->path()->path());
                }
            }
        } catch (AzureException $e) {
            $refused =
                $this->ifMatch !== null && $e->response->getStatusCode() === 412
                || $this->ifNoneMatch !== null && $e->response->getStatusCode() === 409;

            if (!$refused) {
                throw $e;
            }

            $this->closed = true;

            throw $this->exclusive
                ? new FileExistsException('File already exists: ' . $this->path->uri())
                : new FileChangedException('File changed since it was read: ' . $this->path->uri());
        }

        $this->closed = true;
    }

    public function fromResource($resource): self
    {
        if (!is_resource($resource)) {
            throw new InvalidArgumentException(
                'DestinationStream::fromResource expects resource type, given: ' . gettype($resource),
            );
        }

        $meta = stream_get_meta_data($resource);

        if ($meta['seekable']) {
            rewind($resource);
        }

        $this->blocks->fromResource($resource);

        return $this;
    }

    public function isOpen(): bool
    {
        return !$this->closed;
    }

    public function path(): Path
    {
        return $this->path;
    }

    public function version(): string
    {
        return (
            $this->version ?? throw new RuntimeException(
                "{$this->path->uri()} has no version before a successful close()",
            )
        );
    }
}
