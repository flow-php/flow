<?php

declare(strict_types=1);

namespace Flow\Filesystem\Bridge\AsyncAWS\Tests\Unit;

use Flow\Filesystem\Bridge\AsyncAWS\AsyncAWSS3SourceStream;
use Flow\Filesystem\Bridge\AsyncAWS\Tests\Mother\S3ClientMother;
use Flow\Filesystem\Tests\Context\ReadLinesContext;
use PHPUnit\Framework\Attributes\DataProviderExternal;
use PHPUnit\Framework\TestCase;

use function Flow\Filesystem\DSL\path;
use function iterator_to_array;

final class AsyncAWSS3SourceStreamTest extends TestCase
{
    public function test_iterate_reads_many_chunks_from_one_ranged_request(): void
    {
        $calls = [];

        iterator_to_array(
            (new AsyncAWSS3SourceStream(
                path('aws-s3://f.bin'),
                'bucket',
                S3ClientMother::copying(20_000, $calls),
            ))->iterate(8192),
            false,
        );

        static::assertSame(['HeadObject f.bin', 'GetObject f.bin bytes=0-9437183'], $calls);
    }

    public function test_iterate_requests_one_range_per_chunk_above_the_default_range(): void
    {
        $calls = [];

        iterator_to_array(
            (new AsyncAWSS3SourceStream(
                path('aws-s3://f.bin'),
                'bucket',
                S3ClientMother::copying(25_000_000, $calls),
            ))->iterate(10_000_000),
            false,
        );

        static::assertSame(
            [
                'HeadObject f.bin',
                'GetObject f.bin bytes=0-9999999',
                'GetObject f.bin bytes=10000000-19999999',
                'GetObject f.bin bytes=20000000-29999999',
            ],
            $calls,
        );
    }

    public function test_iterate_yields_the_content_in_pieces_of_the_requested_length(): void
    {
        static::assertSame(
            ['abc', 'def', 'gh'],
            iterator_to_array(
                (new AsyncAWSS3SourceStream(
                    path('aws-s3://f.txt'),
                    'bucket',
                    S3ClientMother::serving('abcdefgh'),
                ))->iterate(3),
                false,
            ),
        );
    }

    /**
     * @param non-empty-string $separator
     * @param null|int<1, max> $length
     * @param list<string> $expected
     */
    #[DataProviderExternal(ReadLinesContext::class, 'cases')]
    public function test_read_lines_conforms_to_the_source_stream_contract(
        string $content,
        string $separator,
        ?int $length,
        array $expected,
    ): void {
        static::assertSame(
            $expected,
            iterator_to_array((new AsyncAWSS3SourceStream(
                path('aws-s3://f.txt'),
                'bucket',
                S3ClientMother::serving($content),
            ))->readLines($separator, $length)),
        );
    }

    public function test_read_lines_stops_when_a_read_returns_no_bytes(): void
    {
        static::assertSame(
            [],
            iterator_to_array(
                (new AsyncAWSS3SourceStream(
                    path('aws-s3://f.txt'),
                    'bucket',
                    S3ClientMother::shortRead(5),
                ))->readLines(),
            ),
        );
    }
}
