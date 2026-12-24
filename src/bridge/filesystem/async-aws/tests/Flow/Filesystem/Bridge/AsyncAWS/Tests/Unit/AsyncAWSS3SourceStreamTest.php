<?php

declare(strict_types=1);

namespace Flow\Filesystem\Bridge\AsyncAWS\Tests\Unit;

use AsyncAws\Core\Exception\Http\ClientException;
use Flow\Filesystem\Bridge\AsyncAWS\AsyncAWSS3SourceStream;
use Flow\Filesystem\Bridge\AsyncAWS\Tests\Mother\S3ClientMother;
use Flow\Filesystem\Exception\FileChangedException;
use Flow\Filesystem\Exception\RuntimeException;
use Flow\Filesystem\Tests\Context\ReadLinesContext;
use PHPUnit\Framework\Attributes\DataProviderExternal;
use PHPUnit\Framework\Attributes\TestWith;
use PHPUnit\Framework\TestCase;

use function Flow\Filesystem\DSL\path;
use function iterator_to_array;

final class AsyncAWSS3SourceStreamTest extends TestCase
{
    public function test_iterate_reads_many_chunks_from_one_ranged_request(): void
    {
        $calls = [];

        iterator_to_array(
            new AsyncAWSS3SourceStream(
                path('aws-s3://f.bin'),
                'bucket',
                S3ClientMother::copying(20_000, $calls),
            )->iterate(8192),
            false,
        );

        static::assertSame(['HeadObject f.bin', 'GetObject f.bin bytes=0-9437183'], $calls);
    }

    public function test_iterate_requests_one_range_per_chunk_above_the_default_range(): void
    {
        $calls = [];

        iterator_to_array(
            new AsyncAWSS3SourceStream(
                path('aws-s3://f.bin'),
                'bucket',
                S3ClientMother::copying(25_000_000, $calls),
            )->iterate(10_000_000),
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
                new AsyncAWSS3SourceStream(
                    path('aws-s3://f.txt'),
                    'bucket',
                    S3ClientMother::serving('abcdefgh'),
                )->iterate(3),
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
            iterator_to_array(new AsyncAWSS3SourceStream(
                path('aws-s3://f.txt'),
                'bucket',
                S3ClientMother::serving($content),
            )->readLines($separator, $length)),
        );
    }

    public function test_read_lines_stops_when_a_read_returns_no_bytes(): void
    {
        static::assertSame(
            [],
            iterator_to_array(
                new AsyncAWSS3SourceStream(path('aws-s3://f.txt'), 'bucket', S3ClientMother::shortRead(5))->readLines(),
            ),
        );
    }

    #[TestWith([412, 'PreconditionFailed'])]
    #[TestWith([404, 'NoSuchKey'])]
    public function test_a_file_that_changes_between_two_reads_is_refused(int $status, string $code): void
    {
        $calls = [];
        $stream = new AsyncAWSS3SourceStream(path('aws-s3://f.txt'), 'bucket', S3ClientMother::conditional(
            ['GetObject#2' => S3ClientMother::refusal($status, $code)],
            $calls,
        ));
        $stream->read(3, 0);

        try {
            $stream->read(3, 3);
            static::fail('Expected the changed file to be refused');
        } catch (FileChangedException $e) {
            static::assertSame('File changed since it was read: aws-s3://f.txt', $e->getMessage());
        }

        static::assertSame(
            ['HeadObject f.txt', 'GetObject f.txt if-match="v1"', 'GetObject f.txt if-match="v1"'],
            $calls,
        );
    }

    public function test_a_store_that_ignores_the_condition_is_caught_by_the_answered_etag(): void
    {
        $calls = [];
        $stream = new AsyncAWSS3SourceStream(path('aws-s3://f.txt'), 'bucket', S3ClientMother::conditional([
            'GetObject#2' => [206, ['etag' => '"v2"'], 'new'],
        ], $calls));
        $stream->read(3, 0);

        $this->expectException(FileChangedException::class);

        $stream->read(3, 3);
    }

    #[TestWith([412])]
    #[TestWith([404])]
    public function test_a_file_that_changes_before_its_size_is_asked_is_refused(int $status): void
    {
        $calls = [];
        $stream = new AsyncAWSS3SourceStream(path('aws-s3://f.txt'), 'bucket', S3ClientMother::conditional([
            'HeadObject' => [$status, []],
        ], $calls));
        $stream->content();

        $this->expectException(FileChangedException::class);

        $stream->size();
    }

    public function test_a_read_that_starts_at_the_end_returns_an_empty_string(): void
    {
        $calls = [];
        $stream = new AsyncAWSS3SourceStream(
            path('aws-s3://f.txt'),
            'bucket',
            S3ClientMother::conditional(['GetObject#2' => S3ClientMother::refusal(416, 'InvalidRange')], $calls, 3),
        );

        static::assertSame('abc', $stream->read(3, 0));
        static::assertSame('', $stream->read(3, 3));
    }

    public function test_a_read_at_the_end_sends_no_request(): void
    {
        $calls = [];
        $stream = new AsyncAWSS3SourceStream(
            path('aws-s3://f.txt'),
            'bucket',
            S3ClientMother::conditional([], $calls, 3),
        );
        $stream->read(3, 0);
        $stream->read(3, 3);

        static::assertSame(['HeadObject f.txt', 'GetObject f.txt if-match="v1"'], $calls);
    }

    public function test_a_read_of_an_object_without_a_size_asks_for_the_range(): void
    {
        $calls = [];

        static::assertSame('abc', new AsyncAWSS3SourceStream(
            path('aws-s3://f.txt'),
            'bucket',
            S3ClientMother::conditional([
                'HeadObject' => [200, ['etag' => '"v1"']],
            ], $calls),
        )->read(3, 0));
    }

    public function test_the_first_ranged_read_of_a_missing_file_stays_an_s3_exception(): void
    {
        $calls = [];

        $this->expectException(ClientException::class);

        new AsyncAWSS3SourceStream(path('aws-s3://f.txt'), 'bucket', S3ClientMother::conditional([
            'HeadObject' => [404, []],
        ], $calls))->read(1, 0);
    }

    public function test_a_failed_read_of_an_unchanged_file_is_rethrown(): void
    {
        $calls = [];
        $stream = new AsyncAWSS3SourceStream(path('aws-s3://f.txt'), 'bucket', S3ClientMother::conditional(
            ['GetObject#2' => S3ClientMother::refusal(403, 'AccessDenied')],
            $calls,
        ));
        $stream->content();

        $this->expectException(ClientException::class);

        $stream->content();
    }

    public function test_read_lines_reads_every_range_of_one_version(): void
    {
        $calls = [];

        iterator_to_array(new AsyncAWSS3SourceStream(
            path('aws-s3://f.txt'),
            'bucket',
            S3ClientMother::conditional([], $calls, 6),
        )->readLines(length: 3));

        static::assertSame(
            ['HeadObject f.txt', 'GetObject f.txt if-match="v1"', 'GetObject f.txt if-match="v1"'],
            $calls,
        );
    }

    public function test_the_version_after_a_read_sends_no_request(): void
    {
        $calls = [];
        $stream = new AsyncAWSS3SourceStream(path('aws-s3://f.txt'), 'bucket', S3ClientMother::conditional([], $calls));
        $stream->content();

        static::assertSame('"v1"', $stream->version());
        static::assertSame(['GetObject f.txt'], $calls);
    }

    public function test_the_version_without_a_read_asks_for_the_head(): void
    {
        $calls = [];

        static::assertSame(
            '"v1"',
            new AsyncAWSS3SourceStream(
                path('aws-s3://f.txt'),
                'bucket',
                S3ClientMother::conditional([], $calls),
            )->version(),
        );
        static::assertSame(['HeadObject f.txt'], $calls);
    }

    public function test_a_missing_file_has_no_version(): void
    {
        $calls = [];

        $this->expectException(RuntimeException::class);
        $this->expectExceptionMessageIsOrContains('aws-s3://f.txt has no version, it does not exist');

        new AsyncAWSS3SourceStream(path('aws-s3://f.txt'), 'bucket', S3ClientMother::conditional([
            'HeadObject' => [404, []],
        ], $calls))->version();
    }

    public function test_an_answer_without_an_etag_has_no_version(): void
    {
        $calls = [];

        $this->expectException(RuntimeException::class);
        $this->expectExceptionMessageIsOrContains('aws-s3://f.txt has no version, S3 sent no ETag');

        new AsyncAWSS3SourceStream(path('aws-s3://f.txt'), 'bucket', S3ClientMother::conditional([
            'HeadObject' => [200, []],
        ], $calls))->version();
    }

    public function test_an_object_without_a_gzip_label_is_read_with_one_request(): void
    {
        $calls = [];

        static::assertSame(
            'abc',
            new AsyncAWSS3SourceStream(
                path('aws-s3://f.txt'),
                'bucket',
                S3ClientMother::conditional([], $calls),
            )->content(),
        );
        static::assertSame(['GetObject f.txt'], $calls);
    }

    public function test_a_gzip_label_is_overridden_for_the_same_version_and_every_later_read(): void
    {
        $calls = [];
        $stream = new AsyncAWSS3SourceStream(path('aws-s3://f.txt'), 'bucket', S3ClientMother::conditional([
            'GetObject#1' => [206, ['etag' => '"v1"', 'content-encoding' => 'gzip'], 'unpacked'],
            'GetObject' => [206, ['etag' => '"v1"', 'content-encoding' => 'identity'], 'stored'],
        ], $calls));

        static::assertSame('stored', $stream->content());
        static::assertSame('stored', $stream->content());
        static::assertSame(
            [
                'GetObject f.txt',
                'GetObject f.txt if-match="v1" response-content-encoding=identity',
                'GetObject f.txt if-match="v1" response-content-encoding=identity',
            ],
            $calls,
        );
    }

    public function test_a_gzip_label_of_the_head_is_overridden_at_once(): void
    {
        $calls = [];

        static::assertSame(
            ['abc'],
            iterator_to_array(new AsyncAWSS3SourceStream(path('aws-s3://f.txt'), 'bucket', S3ClientMother::conditional([
                'HeadObject' => [200, ['content-length' => '3', 'etag' => '"v1"', 'content-encoding' => 'gzip']],
            ], $calls))->iterate(3), false),
        );
        static::assertSame(
            ['HeadObject f.txt', 'GetObject f.txt if-match="v1" response-content-encoding=identity'],
            $calls,
        );
    }

    public function test_a_store_that_ignores_the_gzip_override_is_asked_once(): void
    {
        $calls = [];

        new AsyncAWSS3SourceStream(path('aws-s3://f.txt'), 'bucket', S3ClientMother::conditional([
            'GetObject' => [206, ['etag' => '"v1"', 'content-encoding' => 'gzip'], 'unpacked'],
        ], $calls))->content();

        static::assertSame(
            ['GetObject f.txt', 'GetObject f.txt if-match="v1" response-content-encoding=identity'],
            $calls,
        );
    }

    public function test_a_file_that_changes_before_the_gzip_override_is_refused(): void
    {
        $calls = [];
        $stream = new AsyncAWSS3SourceStream(path('aws-s3://f.txt'), 'bucket', S3ClientMother::conditional([
            'GetObject#1' => [206, ['etag' => '"v1"', 'content-encoding' => 'gzip'], 'unpacked'],
            'GetObject#2' => S3ClientMother::refusal(412, 'PreconditionFailed'),
        ], $calls));

        $this->expectException(FileChangedException::class);

        $stream->content();
    }

    public function test_a_refused_gzip_override_is_rethrown(): void
    {
        $calls = [];
        $stream = new AsyncAWSS3SourceStream(path('aws-s3://f.txt'), 'bucket', S3ClientMother::conditional([
            'GetObject#1' => [206, ['etag' => '"v1"', 'content-encoding' => 'gzip'], 'unpacked'],
            'GetObject#2' => S3ClientMother::refusal(400, 'InvalidRequest'),
        ], $calls));

        $this->expectException(ClientException::class);
        $this->expectExceptionMessageIsOrContains('InvalidRequest');

        $stream->content();
    }
}
