<?php

declare(strict_types=1);

namespace Flow\Filesystem\Bridge\AsyncAWS;

use AsyncAws\S3\S3Client;
use Flow\Filesystem\Bridge\AsyncAWS\AsyncAWSS3SourceStream\Range;
use Flow\Filesystem\Path;
use Flow\Filesystem\SourceStream;
use Generator;

use function array_pop;
use function explode;
use function ltrim;
use function max;
use function str_contains;
use function strlen;
use function substr;

final class AsyncAWSS3SourceStream implements SourceStream
{
    private const int RANGE_LENGTH = 1024 * 1024 * 9;

    private ?int $size = null;

    public function __construct(
        private readonly Path $path,
        private readonly string $bucket,
        private readonly S3Client $s3Client,
    ) {}

    public function close(): void {}

    public function content(): string
    {
        return $this->s3Client
            ->getObject([
                'Bucket' => $this->bucket,
                'Key' => ltrim($this->path->path(), '/'),
            ])
            ->getBody()
            ->getContentAsString();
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
        $response = $this->s3Client->getObject([
            'Bucket' => $this->bucket,
            'Key' => ltrim($this->path->path(), '/'),
            'Range' => (new Range($offset, $length))->toString(),
        ]);

        return $response->getBody()->getContentAsString();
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
        if ($this->size === null) {
            $this->size = $this->s3Client->headObject([
                'Bucket' => $this->bucket,
                'Key' => ltrim($this->path->path(), '/'),
            ])->getContentLength();
        }

        return $this->size;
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

            foreach ($this->s3Client
                ->getObject([
                    'Bucket' => $this->bucket,
                    'Key' => ltrim($this->path->path(), '/'),
                    'Range' => (new Range($offset, $rangeLength))->toString(),
                ])
                ->getBody()
                ->getChunks() as $chunk) {
                $received += strlen($chunk);

                yield $chunk;
            }

            if ($received === 0) {
                return;
            }
        }
    }
}
