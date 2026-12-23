<?php

declare(strict_types=1);

namespace Flow\Filesystem\Bridge\Azure\Tests\Double;

use Flow\Azure\SDK\BlobService\BlockBlob\Block;
use Flow\Azure\SDK\BlobService\BlockBlob\BlockList;
use Flow\Azure\SDK\BlobService\BlockBlob\BlockState;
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
use Flow\Azure\SDK\BlobService\ListBlobs\ListBlobOptions;
use Flow\Azure\SDK\BlobService\PutBlockBlob\PutBlockBlobOptions;
use Flow\Azure\SDK\BlobService\PutBlockBlobBlock\PutBlockBlobBlockOptions;
use Flow\Azure\SDK\BlobService\PutBlockBlobBlockList\PutBlockBlobBlockListOptions;
use Flow\Azure\SDK\BlobService\PutBlockBlobBlockList\SimpleXMLSerializer;
use Flow\Azure\SDK\BlobServiceInterface;
use Flow\Azure\SDK\Exception\AzureException;
use Flow\Azure\SDK\Serializer;
use Generator;
use Nyholm\Psr7\Request;
use Nyholm\Psr7\Response;
use RuntimeException;

use function array_key_exists;
use function implode;
use function is_resource;
use function ltrim;
use function preg_match;
use function str_starts_with;
use function stream_get_contents;
use function strlen;
use function substr;

use const PHP_INT_MAX;

final class InMemoryBlobService implements BlobServiceInterface
{
    /** @var array<string, array{content: string, etag: string, blocks: array<string, string>, properties: array<string, string>}> */
    private array $blobs = [];

    /** @var array<string, array{blob: string, content: ?string}> */
    private array $changes = [];

    /** @var array<string, int> */
    private array $counts = [];

    /** @var array<string, int> */
    private array $failures = [];

    private int $reads = 0;

    /** @var array<string, array<string, string>> */
    private array $uncommitted = [];

    private int $writes = 0;

    public function __construct(
        string $content,
        private readonly ?int $reportedSize = null,
        private readonly int $maxReads = PHP_INT_MAX,
        private readonly bool $withEtags = true,
    ) {
        $this->write('f.txt', $content);
    }

    /**
     * @param string $operation "method#n", before its n-th call
     * @param ?string $content null removes the blob
     */
    public function changeBefore(string $operation, string $blob, ?string $content): self
    {
        $this->changes[$operation] = ['blob' => $blob, 'content' => $content];

        return $this;
    }

    /**
     * @param string $operation "method#n", its n-th call
     */
    public function failOn(string $operation, int $status): self
    {
        $this->failures[$operation] = $status;

        return $this;
    }

    public function blob(string $blob): ?string
    {
        return $this->blobs[$blob]['content'] ?? null;
    }

    public function copyBlob(string $fromBlob, string $toBlob, CopyBlobOptions $options = new CopyBlobOptions()): string
    {
        $this->called('copyBlob');

        $source = $this->matching($fromBlob, $options->toHeaders()['x-ms-source-if-match'] ?? null);

        return $this->write($toBlob, $source['content'], properties: $source['properties']);
    }

    public function deleteBlob(string $blob, DeleteBlobOptions $options = new DeleteBlobOptions()): void
    {
        $this->called('deleteBlob');
        $this->matching($blob, $options->toHeaders()['if-match'] ?? null);

        unset($this->blobs[ltrim($blob, '/')]);
    }

    public function deleteBlobs(array $blobs, DeleteBlobsOptions $options = new DeleteBlobsOptions()): void
    {
        foreach ($blobs as $blob) {
            unset($this->blobs[$blob]);
        }
    }

    public function deleteContainer(DeleteContainerOptions $options = new DeleteContainerOptions()): void {}

    public function getBlob(string $blob, GetBlobOptions $options = new GetBlobOptions()): BlobContent
    {
        $this->called('getBlob');

        if (++$this->reads > $this->maxReads) {
            throw new RuntimeException("short-read double: more than {$this->maxReads} reads, the loop does not stop");
        }

        $headers = $options->toHeaders();
        $found = $this->matching($blob, $headers['if-match'] ?? null);
        $content = $found['content'];

        if (array_key_exists('x-ms-range', $headers)) {
            $matches = [];
            preg_match('/bytes=(\d+)-(\d*)/', $headers['x-ms-range'], $matches);
            $start = (int) $matches[1];
            $content = substr($content, $start, $matches[2] === '' ? null : (int) $matches[2] - $start + 1);
        }

        return new BlobContent(new Response(206, $this->withEtags ? ['ETag' => $found['etag']] : [], $content));
    }

    public function getBlobProperties(
        string $blob,
        GetBlobPropertiesOptions $options = new GetBlobPropertiesOptions(),
    ): ?BlobProperties {
        $this->called('getBlobProperties');

        if (!array_key_exists(ltrim($blob, '/'), $this->blobs)) {
            return null;
        }

        $found = $this->matching($blob, $options->toHeaders()['if-match'] ?? null);
        $headers = [
            ...$found['properties'],
            'Content-Length' => (string) ($this->reportedSize ?? strlen($found['content'])),
        ];

        return new BlobProperties(
            new Response(200, $this->withEtags ? [...$headers, 'ETag' => $found['etag']] : $headers),
        );
    }

    public function getBlockBlobBlockList(
        string $blob,
        GetBlockBlobBlockListOptions $options = new GetBlockBlobBlockListOptions(),
    ): BlockList {
        $this->called('getBlockBlobBlockList');
        $list = new BlockList();

        foreach ($this->matching($blob, null)['blocks'] as $id => $content) {
            $list->append(new Block($id, BlockState::COMMITTED, strlen($content)));
        }

        return $list;
    }

    public function getContainerProperties(
        GetContainerPropertiesOptions $options = new GetContainerPropertiesOptions(),
    ): ?ContainerProperties {
        return null;
    }

    public function listBlobs(ListBlobOptions $options = new ListBlobOptions()): Generator
    {
        yield from [];
    }

    public function putBlockBlob(
        string $path,
        $content = null,
        ?int $size = null,
        PutBlockBlobOptions $options = new PutBlockBlobOptions(),
    ): string {
        $this->called('putBlockBlob');
        $this->writable($path, $options->toHeaders());

        return $this->write(
            $path,
            is_resource($content) ? (string) stream_get_contents($content) : (string) $content,
            properties: $this->properties($options->toHeaders()),
        );
    }

    public function putBlockBlobBlock(
        string $path,
        string $blockId,
        $content,
        int $size,
        PutBlockBlobBlockOptions $options = new PutBlockBlobBlockOptions(),
    ): void {
        $this->called('putBlockBlobBlock');

        $this->uncommitted[ltrim($path, '/')][$blockId] = is_resource($content)
            ? (string) stream_get_contents($content)
            : (string) $content;
    }

    public function putBlockBlobBlockFromBlob(
        string $path,
        string $blockId,
        string $sourceBlob,
        int $first,
        int $last,
        PutBlockBlobBlockOptions $options = new PutBlockBlobBlockOptions(),
    ): void {
        $this->called('putBlockBlobBlockFromBlob');
        $source = $this->matching($sourceBlob, $options->toHeaders()['x-ms-source-if-match'] ?? null);

        $this->uncommitted[ltrim($path, '/')][$blockId] = substr($source['content'], $first, $last - $first + 1);
    }

    public function putBlockBlobBlockList(
        string $path,
        BlockList $blockList,
        PutBlockBlobBlockListOptions $options = new PutBlockBlobBlockListOptions(),
        Serializer $serializer = new SimpleXMLSerializer(),
    ): string {
        $this->called('putBlockBlobBlockList');
        $this->writable($path, $options->toHeaders());

        $name = ltrim($path, '/');
        $known = [...($this->blobs[$name]['blocks'] ?? []), ...($this->uncommitted[$name] ?? [])];
        $blocks = [];

        foreach ($blockList->all() as $block) {
            $blocks[$block->id] = $known[$block->id] ?? throw $this->refusal('putBlockBlobBlockList', 400);
        }

        return $this->write($path, implode('', $blocks), $blocks, $this->properties($options->toHeaders()));
    }

    public function putContainer(CreateContainerOptions $options = new CreateContainerOptions()): void {}

    private function called(string $operation): void
    {
        $this->counts[$operation] = ($this->counts[$operation] ?? 0) + 1;
        $call = $operation . '#' . $this->counts[$operation];

        if (array_key_exists($call, $this->changes)) {
            ['blob' => $blob, 'content' => $content] = $this->changes[$call];

            if ($content === null) {
                unset($this->blobs[$blob]);
            } else {
                $this->write($blob, $content);
            }
        }

        if (array_key_exists($call, $this->failures)) {
            throw $this->refusal($operation, $this->failures[$call]);
        }
    }

    /**
     * @return array{content: string, etag: string, blocks: array<string, string>, properties: array<string, string>}
     */
    private function matching(string $blob, ?string $etag): array
    {
        $found = $this->blobs[ltrim($blob, '/')] ?? throw $this->refusal($blob, 404, 'BlobNotFound');

        if ($etag !== null && $etag !== $found['etag']) {
            throw $this->refusal($blob, 412);
        }

        return $found;
    }

    /**
     * @param array<string, string> $headers
     *
     * @return array<string, string>
     */
    private function properties(array $headers): array
    {
        $properties = [];

        foreach ($headers as $name => $value) {
            if (str_starts_with($name, 'x-ms-meta-')) {
                $properties[$name] = $value;
            } elseif (str_starts_with($name, 'x-ms-blob-') && $name !== 'x-ms-blob-type') {
                $properties[substr($name, strlen('x-ms-blob-'))] = $value;
            }
        }

        return $properties;
    }

    private function refusal(string $endpoint, int $status, string $errorCode = ''): AzureException
    {
        return new AzureException(
            $endpoint,
            new Request('GET', 'http://azurite'),
            new Response($status, ['x-ms-error-code' => $errorCode]),
        );
    }

    /**
     * @param array<string, string> $headers
     */
    private function writable(string $blob, array $headers): void
    {
        $etag = $this->blobs[ltrim($blob, '/')]['etag'] ?? null;

        if (array_key_exists('If-None-Match', $headers) && $etag !== null) {
            throw $this->refusal($blob, 409);
        }

        if (array_key_exists('if-match', $headers) && $headers['if-match'] !== $etag) {
            throw $this->refusal($blob, 412);
        }
    }

    /**
     * @param array<string, string> $blocks
     * @param array<string, string> $properties
     *
     * @return non-empty-string
     */
    private function write(string $blob, string $content, array $blocks = [], array $properties = []): string
    {
        $name = ltrim($blob, '/');
        $etag = '"' . ++$this->writes . '"';
        $this->blobs[$name] = [
            'content' => $content,
            'etag' => $etag,
            'blocks' => $blocks,
            'properties' => $properties,
        ];
        unset($this->uncommitted[$name]);

        return $etag;
    }
}
