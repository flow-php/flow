<?php

declare(strict_types=1);

namespace Flow\Filesystem\Bridge\Azure;

use Flow\Azure\SDK\BlobService\GetBlob\BlobContent;
use Flow\Azure\SDK\BlobService\GetBlob\GetBlobOptions;
use Flow\Azure\SDK\BlobService\GetBlob\Range;
use Flow\Azure\SDK\BlobService\GetBlobProperties\BlobProperties;
use Flow\Azure\SDK\BlobService\GetBlobProperties\GetBlobPropertiesOptions;
use Flow\Azure\SDK\BlobServiceInterface;
use Flow\Azure\SDK\Exception\AzureException;
use Flow\Filesystem\Exception\FileChangedException;
use Flow\Filesystem\Exception\RuntimeException;
use Flow\Filesystem\Path;
use Flow\Filesystem\SourceStream;
use Generator;

use function array_pop;
use function explode;
use function fclose;
use function feof;
use function fread;
use function in_array;
use function intdiv;
use function max;
use function str_contains;
use function strlen;
use function substr;

final class AzureBlobSourceStream implements SourceStream
{
    private const int BODY_CHUNK_LENGTH = 1024 * 64;

    private const int RANGE_LENGTH = 1024 * 1024 * 9;

    private ?BlobProperties $blobProperties = null;

    /**
     * @var null|non-empty-string
     */
    private ?string $etag = null;

    public function __construct(
        private readonly Path $path,
        private readonly BlobServiceInterface $blobService,
    ) {}

    public function close(): void
    {
        // do nothing as we can't close Azure Blob since we are just reading parts of it at once
    }

    public function content(): string
    {
        return $this->blob(new GetBlobOptions())->content();
    }

    public function isOpen(): bool
    {
        return true;
    }

    public function iterate(int $length = 1): Generator
    {
        $size = $this->size() ?? 0;
        $rangeLength = $length * max(1, intdiv(self::RANGE_LENGTH, $length));

        for ($offset = 0; $offset < $size; $offset += $rangeLength) {
            $range = $this->read($rangeLength, $offset);

            for ($position = 0, $rangeSize = strlen($range); $position < $rangeSize; $position += $length) {
                yield substr($range, $position, $length);
            }
        }
    }

    public function path(): Path
    {
        return $this->path;
    }

    public function read(int $length, int $offset): string
    {
        $size = $this->size();
        $start = $offset < 0 ? max(0, ($size ?? 0) + $offset) : $offset;

        if ($size !== null && $start >= $size) {
            return '';
        }

        return $this->blob(new GetBlobOptions()->withRange(new Range($start, $start + $length - 1)))->content();
    }

    public function readLines(string $separator = "\n", ?int $length = null): Generator
    {
        $content = '';

        foreach ($this->chunks($length ?? self::RANGE_LENGTH) as $chunk) {
            $content .= $chunk;

            if (!str_contains($content, $separator)) {
                continue;
            }

            $lines = explode($separator, $content);
            $content = array_pop($lines);

            foreach ($lines as $line) {
                yield $line;
            }
        }

        if ($content !== '') {
            yield $content;
        }
    }

    public function size(): ?int
    {
        return ($this->blobProperties ??= $this->properties())?->size();
    }

    public function version(): string
    {
        if ($this->etag === null && $this->properties() === null) {
            throw new RuntimeException("{$this->path->uri()} has no version, it does not exist");
        }

        return $this->etag ?? throw new RuntimeException("{$this->path->uri()} has no version, Azure sent no ETag");
    }

    /**
     * @throws FileChangedException
     */
    private function blob(GetBlobOptions $options): BlobContent
    {
        if ($this->etag !== null) {
            $options->withIfMatch($this->etag);
        }

        try {
            $blob = $this->blobService->getBlob($this->path->path(), $options);
        } catch (AzureException $e) {
            throw $this->refusal($e);
        }

        $this->pin($blob->etag());

        return $blob;
    }

    /**
     * @param null|non-empty-string $etag
     *
     * @throws FileChangedException
     */
    private function pin(?string $etag): void
    {
        if ($this->etag !== null && $etag !== null && $etag !== $this->etag) {
            throw new FileChangedException('File changed since it was read: ' . $this->path->uri());
        }

        $this->etag ??= $etag;
    }

    /**
     * @throws FileChangedException
     */
    private function properties(): ?BlobProperties
    {
        $options = new GetBlobPropertiesOptions();

        if ($this->etag !== null) {
            $options->withIfMatch($this->etag);
        }

        try {
            $properties = $this->blobService->getBlobProperties($this->path->path(), $options);
        } catch (AzureException $e) {
            throw $this->refusal($e);
        }

        if ($properties === null && $this->etag !== null) {
            throw new FileChangedException('File changed since it was read: ' . $this->path->uri());
        }

        $this->pin($properties?->etag());

        return $properties;
    }

    private function refusal(AzureException $e): AzureException|FileChangedException
    {
        return $this->etag !== null && in_array($e->response->getStatusCode(), [404, 412], true)
            ? new FileChangedException('File changed since it was read: ' . $this->path->uri(), previous: $e)
            : $e;
    }

    /**
     * @param int<1, max> $rangeLength
     *
     * @return Generator<string>
     */
    private function chunks(int $rangeLength): Generator
    {
        $size = $this->size() ?? 0;

        for ($offset = 0; $offset < $size; $offset += $rangeLength) {
            $body = $this->blob(new GetBlobOptions()->withRange(new Range(
                $offset,
                $offset + $rangeLength - 1,
            )))->stream();
            $received = 0;

            while (!feof($body)) {
                $chunk = (string) fread($body, self::BODY_CHUNK_LENGTH);
                $received += strlen($chunk);

                yield $chunk;
            }

            fclose($body);

            if ($received === 0) {
                return;
            }
        }
    }
}
