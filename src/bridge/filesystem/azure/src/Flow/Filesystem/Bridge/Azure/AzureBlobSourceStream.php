<?php

declare(strict_types=1);

namespace Flow\Filesystem\Bridge\Azure;

use Flow\Azure\SDK\BlobService\GetBlob\GetBlobOptions;
use Flow\Azure\SDK\BlobService\GetBlob\Range;
use Flow\Azure\SDK\BlobService\GetBlobProperties\BlobProperties;
use Flow\Azure\SDK\BlobServiceInterface;
use Flow\Filesystem\Path;
use Flow\Filesystem\SourceStream;
use Generator;

use function array_pop;
use function explode;
use function fclose;
use function feof;
use function fread;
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
        return $this->blobService->getBlob($this->path->path())->content();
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
        $offset = $offset < 0 ? ($this->size() ?? 0) + $offset : $offset;

        return $this->blobService
            ->getBlob($this->path->path(), (new GetBlobOptions())->withRange(new Range($offset, $offset + $length - 1)))
            ->content();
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
        if ($this->blobProperties === null) {
            $this->blobProperties = $this->blobService->getBlobProperties($this->path->path());
        }

        return $this->blobProperties?->size();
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
            $body = $this->blobService
                ->getBlob(
                    $this->path->path(),
                    (new GetBlobOptions())->withRange(new Range($offset, $offset + $rangeLength - 1)),
                )
                ->stream();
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
