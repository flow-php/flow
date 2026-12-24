<?php

declare(strict_types=1);

namespace Flow\Filesystem\Bridge\AsyncAWS;

use AsyncAws\Core\Exception\Http\ClientException;
use AsyncAws\S3\Exception\NoSuchKeyException;
use AsyncAws\S3\Result\GetObjectOutput;
use AsyncAws\S3\Result\HeadObjectOutput;
use AsyncAws\S3\S3Client;
use Flow\Filesystem\Bridge\AsyncAWS\AsyncAWSS3SourceStream\Range;
use Flow\Filesystem\Exception\FileChangedException;
use Flow\Filesystem\Exception\RuntimeException;
use Flow\Filesystem\Path;
use Flow\Filesystem\SourceStream;
use Generator;

use function array_pop;
use function explode;
use function in_array;
use function ltrim;
use function max;
use function str_contains;
use function strlen;
use function substr;

final class AsyncAWSS3SourceStream implements SourceStream
{
    private const int RANGE_LENGTH = 1024 * 1024 * 9;

    /**
     * @var null|non-empty-string
     */
    private ?string $etag = null;

    private bool $gzipLabel = false;

    private ?int $size = null;

    public function __construct(
        private readonly Path $path,
        private readonly string $bucket,
        private readonly S3Client $s3Client,
    ) {}

    public function close(): void {}

    public function content(): string
    {
        return $this->object()->getBody()->getContentAsString();
    }

    public function isOpen(): bool
    {
        return true;
    }

    public function iterate(int $length = 1): Generator
    {
        $buffer = '';

        foreach ($this->chunks(max($length, self::RANGE_LENGTH)) as $chunk) {
            $buffer .= $chunk;
            $position = 0;

            for ($last = strlen($buffer) - $length; $position <= $last; $position += $length) {
                yield substr($buffer, $position, $length);
            }

            $buffer = substr($buffer, $position);
        }

        if ($buffer !== '') {
            yield $buffer;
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

        return $this->object(new Range($start, $length))->getBody()->getContentAsString();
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
        return $this->size ??= $this->head()->getContentLength();
    }

    public function version(): string
    {
        if ($this->etag === null) {
            try {
                $this->head();
            } catch (NoSuchKeyException $e) {
                throw new RuntimeException("{$this->path->uri()} has no version, it does not exist", previous: $e);
            }
        }

        return $this->etag ?? throw new RuntimeException("{$this->path->uri()} has no version, S3 sent no ETag");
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
            $received = 0;

            foreach ($this->object(new Range($offset, $rangeLength))->getBody()->getChunks() as $chunk) {
                $received += strlen($chunk);

                yield $chunk;
            }

            if ($received === 0) {
                return;
            }
        }
    }

    /**
     * @throws FileChangedException
     */
    private function head(): HeadObjectOutput
    {
        try {
            $head = $this->s3Client->headObject([
                'Bucket' => $this->bucket,
                'Key' => ltrim($this->path->path(), '/'),
                'IfMatch' => $this->etag,
            ]);
            $etag = $head->getEtag();
        } catch (ClientException $e) {
            throw $this->refusal($e);
        }

        $this->pin($etag);
        $this->gzipLabel = $this->gzipLabel || $head->getContentEncoding() === 'gzip';

        return $head;
    }

    /**
     * @throws FileChangedException
     */
    private function object(?Range $range = null): GetObjectOutput
    {
        try {
            $object = $this->s3Client->getObject([
                'Bucket' => $this->bucket,
                'Key' => ltrim($this->path->path(), '/'),
                'Range' => $range?->toString(),
                'IfMatch' => $this->etag,
                // the HTTP client unpacks a body with a gzip label, size() and ranges count the stored bytes
                'ResponseContentEncoding' => $this->gzipLabel ? 'identity' : null,
            ]);
            $etag = $object->getEtag();
        } catch (ClientException $e) {
            throw $this->refusal($e);
        }

        $this->pin($etag);

        if ($this->gzipLabel || $object->getContentEncoding() !== 'gzip') {
            return $object;
        }

        $object->cancel();
        $this->gzipLabel = true;

        return $this->object($range);
    }

    /**
     * @throws FileChangedException
     */
    private function pin(?string $etag): void
    {
        if ($etag === null || $etag === '') {
            return;
        }

        if ($this->etag !== null && $etag !== $this->etag) {
            throw new FileChangedException('File changed since it was read: ' . $this->path->uri());
        }

        $this->etag = $etag;
    }

    private function refusal(ClientException $e): ClientException|FileChangedException
    {
        return $this->etag !== null && in_array($e->getResponse()->getStatusCode(), [404, 412], true)
            ? new FileChangedException('File changed since it was read: ' . $this->path->uri(), previous: $e)
            : $e;
    }
}
