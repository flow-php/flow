<?php

declare(strict_types=1);

namespace Flow\Filesystem\Bridge\AsyncAWS\Tests\Unit;

use AsyncAws\Core\Exception\Http\ClientException;
use AsyncAws\Core\Exception\Http\ServerException;
use AsyncAws\S3\S3Client;
use Flow\Filesystem\Bridge\AsyncAWS\AsyncAWSS3Filesystem;
use Flow\Filesystem\Bridge\AsyncAWS\Options;
use Flow\Filesystem\Bridge\AsyncAWS\Tests\Mother\S3ClientMother;
use Flow\Filesystem\Exception\FileChangedException;
use Flow\Filesystem\Exception\FileExistsException;
use Flow\Filesystem\Exception\InvalidSchemeException;
use Flow\Filesystem\Exception\RuntimeException;
use Flow\Filesystem\Stream\BlockFactory;
use Flow\Types\Exception\InvalidArgumentException;
use PHPUnit\Framework\Attributes\TestWith;
use PHPUnit\Framework\TestCase;

use function array_map;
use function array_values;
use function end;
use function Flow\Filesystem\Bridge\AsyncAWS\DSL\aws_s3_filesystem;
use function Flow\Filesystem\Bridge\AsyncAWS\DSL\aws_s3_filesystem_options;
use function Flow\Filesystem\DSL\path;
use function iterator_to_array;
use function preg_grep;
use function range;

final class AsyncAWSS3FilesystemTest extends TestCase
{
    public function test_append_to_rejects_mismatched_scheme(): void
    {
        $this->expectException(InvalidSchemeException::class);
        $this->expectExceptionMessageIsOrContains(
            'Scheme "file://" is not supported by this protocol. Expected scheme is "aws-s3://"',
        );

        aws_s3_filesystem('bucket', $this->createStub(S3Client::class))->appendTo(path('file:///var/foo.txt'));
    }

    public function test_list_rejects_mismatched_scheme(): void
    {
        $this->expectException(InvalidSchemeException::class);

        iterator_to_array(aws_s3_filesystem('bucket', $this->createStub(S3Client::class))->list(path(
            'file:///var/foo.txt',
        )));
    }

    public function test_mv_rejects_mismatched_destination_scheme(): void
    {
        $this->expectException(InvalidSchemeException::class);

        aws_s3_filesystem('bucket', $this->createStub(S3Client::class))->mv(
            path('aws-s3://var/a.txt'),
            path('file:///var/b.txt'),
        );
    }

    public function test_mv_rejects_mismatched_source_scheme(): void
    {
        $this->expectException(InvalidSchemeException::class);

        aws_s3_filesystem('bucket', $this->createStub(S3Client::class))->mv(
            path('file:///var/a.txt'),
            path('aws-s3://var/b.txt'),
        );
    }

    public function test_read_from_rejects_mismatched_scheme(): void
    {
        $this->expectException(InvalidSchemeException::class);

        aws_s3_filesystem('bucket', $this->createStub(S3Client::class))->readFrom(path('file:///var/foo.txt'));
    }

    public function test_rm_rejects_mismatched_scheme(): void
    {
        $this->expectException(InvalidSchemeException::class);

        aws_s3_filesystem('bucket', $this->createStub(S3Client::class))->rm(path('file:///var/foo.txt'));
    }

    public function test_status_rejects_mismatched_scheme(): void
    {
        $this->expectException(InvalidSchemeException::class);

        aws_s3_filesystem('bucket', $this->createStub(S3Client::class))->status(path('file:///var/foo.txt'));
    }

    public function test_supports_only_its_own_scheme(): void
    {
        $filesystem = aws_s3_filesystem('bucket', $this->createStub(S3Client::class));

        static::assertTrue($filesystem->supports(path('aws-s3://bucket/orders.csv')));
        static::assertFalse($filesystem->supports(path('file:///var/foo.txt')));
    }

    public function test_write_to_rejects_mismatched_scheme(): void
    {
        $this->expectException(InvalidSchemeException::class);

        aws_s3_filesystem('bucket', $this->createStub(S3Client::class))->writeTo(path('file:///var/foo.txt'));
    }

    public function test_a_configured_filesystem_round_trips_its_configuration(): void
    {
        $filesystem = aws_s3_filesystem(
            'bucket',
            ['region' => 'eu-west-1', 'accessKeyId' => 'k', 'accessKeySecret' => 's'],
            protocol: 'warehouse',
        );
        $configuration = $filesystem->normalize();

        static::assertNotNull($configuration);
        static::assertSame('warehouse', $configuration['protocol']);
        static::assertSame('bucket', $configuration['bucket']);
        static::assertSame(
            ['region' => 'eu-west-1', 'accessKeyId' => 'k', 'accessKeySecret' => 's'],
            $configuration['client'],
        );
        static::assertSame($configuration, AsyncAWSS3Filesystem::fromArray($configuration)->normalize());
    }

    public function test_a_filesystem_over_a_live_client_has_no_configuration(): void
    {
        static::assertNull(aws_s3_filesystem('bucket', $this->createStub(S3Client::class))->normalize());
    }

    public function test_a_filesystem_with_a_custom_block_factory_has_no_configuration(): void
    {
        static::assertNull(
            aws_s3_filesystem(
                'bucket',
                ['region' => 'eu-west-1'],
                new Options()->withBlockFactory($this->createStub(BlockFactory::class)),
            )->normalize(),
        );
    }

    public function test_a_configuration_without_a_bucket_is_refused(): void
    {
        $this->expectException(InvalidArgumentException::class);

        AsyncAWSS3Filesystem::fromArray(['protocol' => 'aws-s3', 'client' => [], 'options' => []]);
    }

    public function test_description_round_trip_keeps_http_limits_and_copy_part_size(): void
    {
        $configuration = aws_s3_filesystem(
            'bucket',
            ['region' => 'eu-west-1', 'http' => ['timeout' => 1, 'max_duration' => 2, 'max_retries' => 0]],
            aws_s3_filesystem_options()->withCopyPartSize(5 * 1024 * 1024),
        )->normalize();

        static::assertNotNull($configuration);
        static::assertSame(
            ['timeout' => 1, 'max_duration' => 2, 'max_retries' => 0],
            $configuration['client']['http'] ?? null,
        );
        static::assertSame(5242880, $configuration['options']['copy_part_size']);
        static::assertSame($configuration, AsyncAWSS3Filesystem::fromArray($configuration)->normalize());
    }

    public function test_mv_above_copy_part_size_copies_in_ranged_parts(): void
    {
        $calls = [];

        aws_s3_filesystem(
            'bucket',
            S3ClientMother::copying((5 * 1024 * 1024 * 2) + 1, $calls),
            aws_s3_filesystem_options()->withCopyPartSize(5 * 1024 * 1024),
        )->mv(path('aws-s3://src'), path('aws-s3://dst'));

        static::assertSame(
            [
                'HeadObject src',
                'CreateMultipartUpload dst',
                'UploadPartCopy dst bytes=0-5242879',
                'UploadPartCopy dst bytes=5242880-10485759',
                'UploadPartCopy dst bytes=10485760-10485760',
                'CompleteMultipartUpload dst',
                'DeleteObject src',
            ],
            $calls,
        );
    }

    public function test_mv_onto_itself_sends_no_request(): void
    {
        $calls = [];

        static::assertTrue(aws_s3_filesystem(
            'bucket',
            S3ClientMother::copying(12 * 1024 * 1024, $calls),
            aws_s3_filesystem_options()->withCopyPartSize(5 * 1024 * 1024),
        )->mv(path('aws-s3://a.bin'), path('aws-s3://a.bin')));
        static::assertSame([], $calls);
    }

    public function test_mv_at_copy_part_size_is_one_copy_object(): void
    {
        $calls = [];

        aws_s3_filesystem(
            'bucket',
            S3ClientMother::copying(5 * 1024 * 1024, $calls),
            aws_s3_filesystem_options()->withCopyPartSize(5 * 1024 * 1024),
        )->mv(path('aws-s3://src'), path('aws-s3://dst'));

        static::assertSame(['HeadObject src', 'CopyObject dst', 'DeleteObject src'], $calls);
    }

    public function test_mv_with_one_copy_object_url_encodes_the_copy_source(): void
    {
        $copySources = [];

        aws_s3_filesystem(
            'bucket',
            S3ClientMother::copyingWithSources(5 * 1024 * 1024, $copySources),
            aws_s3_filesystem_options()->withCopyPartSize(5 * 1024 * 1024),
        )->mv(path('aws-s3://dir/a b#%41.csv'), path('aws-s3://dst'));

        static::assertSame(['bucket/dir/a%20b%23%2541.csv'], $copySources);
    }

    public function test_mv_with_part_copies_url_encodes_the_copy_source_of_each_part(): void
    {
        $copySources = [];

        aws_s3_filesystem(
            'bucket',
            S3ClientMother::copyingWithSources((5 * 1024 * 1024) + 1, $copySources),
            aws_s3_filesystem_options()->withCopyPartSize(5 * 1024 * 1024),
        )->mv(path('aws-s3://dir/a b#%41.csv'), path('aws-s3://dst'));

        static::assertSame(['bucket/dir/a%20b%23%2541.csv', 'bucket/dir/a%20b%23%2541.csv'], $copySources);
    }

    public function test_mv_aborts_and_keeps_the_source_when_a_part_copy_fails(): void
    {
        $calls = [];

        try {
            aws_s3_filesystem(
                'bucket',
                S3ClientMother::copyingWithStatusOn(12 * 1024 * 1024, 'UploadPartCopy#2', 500, $calls),
                aws_s3_filesystem_options()->withCopyPartSize(5 * 1024 * 1024),
            )->mv(path('aws-s3://src'), path('aws-s3://dst'));
            static::fail('Expected the failed part copy to fail the move');
        } catch (ServerException) {
        }

        static::assertSame('AbortMultipartUpload dst', end($calls));
        static::assertNotContains('DeleteObject src', $calls);
    }

    public function test_mv_keeps_the_source_when_copy_object_answers_error_xml(): void
    {
        $calls = [];

        try {
            aws_s3_filesystem(
                'bucket',
                S3ClientMother::copyingWithErrorXmlOn(1024, 'CopyObject', $calls),
                aws_s3_filesystem_options()->withCopyPartSize(5 * 1024 * 1024),
            )->mv(path('aws-s3://src'), path('aws-s3://dst'));
            static::fail('Expected the error XML to fail the move');
        } catch (RuntimeException $e) {
            static::assertSame(
                'S3 CopyObject of "aws-s3://src" to "aws-s3://dst" returned no ETag, the copy failed and "aws-s3://src" is kept',
                $e->getMessage(),
            );
        }

        static::assertNotContains('DeleteObject src', $calls);
    }

    public function test_mv_aborts_when_a_part_copy_answers_error_xml(): void
    {
        $calls = [];

        try {
            aws_s3_filesystem(
                'bucket',
                S3ClientMother::copyingWithErrorXmlOn(12 * 1024 * 1024, 'UploadPartCopy', $calls),
                aws_s3_filesystem_options()->withCopyPartSize(5 * 1024 * 1024),
            )->mv(path('aws-s3://src'), path('aws-s3://dst'));
            static::fail('Expected the error XML to fail the move');
        } catch (RuntimeException $e) {
            static::assertSame(
                'S3 UploadPartCopy of part 1 from "aws-s3://src" to "aws-s3://dst" returned no ETag, the upload is aborted',
                $e->getMessage(),
            );
        }

        static::assertContains('AbortMultipartUpload dst', $calls);
        static::assertNotContains('DeleteObject src', $calls);
    }

    public function test_mv_aborts_when_complete_answers_error_xml(): void
    {
        $calls = [];

        try {
            aws_s3_filesystem(
                'bucket',
                S3ClientMother::copyingWithErrorXmlOn(12 * 1024 * 1024, 'CompleteMultipartUpload', $calls),
                aws_s3_filesystem_options()->withCopyPartSize(5 * 1024 * 1024),
            )->mv(path('aws-s3://src'), path('aws-s3://dst'));
            static::fail('Expected the error XML to fail the move');
        } catch (RuntimeException $e) {
            static::assertSame(
                'S3 CompleteMultipartUpload of "aws-s3://dst" returned no ETag, the upload is aborted',
                $e->getMessage(),
            );
        }

        static::assertContains('AbortMultipartUpload dst', $calls);
        static::assertNotContains('DeleteObject src', $calls);
    }

    public function test_rm_of_a_directory_sends_one_delete_objects(): void
    {
        $calls = [];

        static::assertTrue(aws_s3_filesystem('bucket', S3ClientMother::answering([
            'HeadObject' => [404, []],
            'ListObjectsV2' => [200, [], S3ClientMother::listing('dir/a.txt', 'dir/b.txt', 'dir/c.txt')],
            'DeleteObject' => [204, []],
            'DeleteObjects' => [200, [], S3ClientMother::deleteResult()],
        ], $calls))->rm(path('aws-s3://dir')));

        static::assertSame(['HeadObject', 'ListObjectsV2', 'DeleteObjects'], $calls);
    }

    public function test_rm_without_bulk_delete_sends_one_delete_object_per_key(): void
    {
        $calls = [];

        static::assertTrue(aws_s3_filesystem(
            'bucket',
            S3ClientMother::answering([
                'HeadObject' => [404, []],
                'ListObjectsV2' => [200, [], S3ClientMother::listing('dir/a.txt', 'dir/b.txt', 'dir/c.txt')],
                'DeleteObject' => [204, []],
                'DeleteObjects' => [200, [], S3ClientMother::deleteResult()],
            ], $calls),
            aws_s3_filesystem_options()->withBulkDelete(false),
        )->rm(path('aws-s3://dir')));

        static::assertSame(['HeadObject', 'ListObjectsV2', 'DeleteObject', 'DeleteObject', 'DeleteObject'], $calls);
    }

    public function test_rm_of_a_pattern_sends_one_delete_objects_per_1000_keys(): void
    {
        $calls = [];

        static::assertTrue(aws_s3_filesystem('bucket', S3ClientMother::answering([
            'ListObjectsV2' => [
                200,
                [],
                S3ClientMother::listing(...array_map(
                    static fn(int $index): string => "dir/{$index}.csv",
                    range(0, 1000),
                )),
            ],
            'DeleteObject' => [204, []],
            'DeleteObjects' => [200, [], S3ClientMother::deleteResult()],
        ], $calls))->rm(path('aws-s3://dir/*.csv')));

        static::assertSame(['ListObjectsV2', 'DeleteObjects', 'DeleteObjects'], $calls);
    }

    public function test_rm_of_a_non_empty_directory_without_recursion_sends_no_delete(): void
    {
        $calls = [];

        try {
            aws_s3_filesystem('bucket', S3ClientMother::answering([
                'HeadObject' => [404, []],
                'ListObjectsV2' => [200, [], S3ClientMother::listing('dir/a.txt')],
            ], $calls))->rm(path('aws-s3://dir'), recursive: false);

            static::fail('rm() of a non-empty directory without recursion must throw');
        } catch (RuntimeException $exception) {
            static::assertSame('Directory aws-s3://dir was not removed: it is not empty', $exception->getMessage());
        }

        static::assertSame(['HeadObject', 'ListObjectsV2'], $calls);
    }

    public function test_rm_of_a_refusal_without_a_key_throws_with_the_error_code(): void
    {
        $calls = [];

        try {
            aws_s3_filesystem('bucket', S3ClientMother::answering([
                'ListObjectsV2' => [200, [], S3ClientMother::listing('dir/a.csv')],
                'DeleteObjects' => [
                    200,
                    [],
                    '<?xml version="1.0" encoding="UTF-8"?><DeleteResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">'
                        . '<Error><Code>InternalError</Code><Message>InternalError</Message></Error></DeleteResult>',
                ],
            ], $calls))->rm(path('aws-s3://dir/*.csv'));

            static::fail('rm() of a refusal without a key must throw');
        } catch (RuntimeException $exception) {
            static::assertSame(
                '1 of 1 paths were not removed, the first is aws-s3://: InternalError',
                $exception->getMessage(),
            );
        }

        static::assertSame(['ListObjectsV2', 'DeleteObjects'], $calls);
    }

    public function test_rm_of_refused_keys_throws_before_the_next_delete_objects(): void
    {
        $calls = [];

        try {
            aws_s3_filesystem('bucket', S3ClientMother::answering([
                'ListObjectsV2' => [
                    200,
                    [],
                    S3ClientMother::listing(...array_map(
                        static fn(int $index): string => "dir/{$index}.csv",
                        range(0, 1000),
                    )),
                ],
                'DeleteObjects' => [
                    200,
                    [],
                    S3ClientMother::deleteResult(
                        'dir/7.csv:AccessDenied',
                        'dir/8.csv:AccessDenied',
                        'dir/9.csv:AccessDenied',
                    ),
                ],
            ], $calls))->rm(path('aws-s3://dir/*.csv'));

            static::fail('rm() of refused keys must throw');
        } catch (RuntimeException $exception) {
            static::assertSame(
                '3 of 1000 paths were not removed, the first is aws-s3://dir/7.csv: AccessDenied',
                $exception->getMessage(),
            );
        }

        static::assertSame(['ListObjectsV2', 'DeleteObjects'], $calls);
    }

    #[TestWith([null])]
    #[TestWith(['https://s3.eu-west-1.amazonaws.com'])]
    #[TestWith(['https://s3.cn-north-1.amazonaws.com.cn'])]
    public function test_replace_on_an_aws_endpoint_commits_with_the_version(?string $endpoint): void
    {
        $calls = [];
        $stream = aws_s3_filesystem('bucket', S3ClientMother::conditional([], $calls, endpoint: $endpoint))->replace(
            path('aws-s3://f.txt'),
            '"v1"',
        );
        $stream->append('new')->close();

        static::assertSame('CompleteMultipartUpload f.txt if-match="v1"', end($calls));
        static::assertSame('"copied"', $stream->version());
    }

    #[TestWith(['http://localhost:9000'])]
    #[TestWith(['https://amazonaws.com.example.org'])]
    public function test_replace_on_an_undeclared_endpoint_is_refused(string $endpoint): void
    {
        $calls = [];

        try {
            aws_s3_filesystem('bucket', S3ClientMother::conditional([], $calls, endpoint: $endpoint))->replace(
                path('aws-s3://f.txt'),
                '"v1"',
            );
            static::fail('Expected the undeclared endpoint to be refused');
        } catch (RuntimeException $e) {
            static::assertStringContainsString($endpoint, $e->getMessage());
            static::assertStringContainsString('Options::withConditionalWrites()', $e->getMessage());
        }

        static::assertSame([], $calls);
    }

    public function test_replace_on_a_declared_endpoint_commits_with_the_version(): void
    {
        $calls = [];
        aws_s3_filesystem(
            'bucket',
            S3ClientMother::conditional([], $calls, endpoint: 'http://localhost:9000'),
            aws_s3_filesystem_options()->withConditionalWrites(),
        )
            ->replace(path('aws-s3://f.txt'), '"v1"')
            ->close();

        static::assertSame('CompleteMultipartUpload f.txt if-match="v1"', end($calls));
    }

    public function test_replace_rejects_mismatched_scheme(): void
    {
        $this->expectException(InvalidSchemeException::class);

        aws_s3_filesystem('bucket', $this->createStub(S3Client::class))->replace(path('file:///var/foo.txt'), '"v1"');
    }

    public function test_replace_refuses_the_system_tmp_directory(): void
    {
        $filesystem = aws_s3_filesystem('bucket', $this->createStub(S3Client::class));

        $this->expectException(RuntimeException::class);
        $this->expectExceptionMessageIsOrContains('Cannot write to system tmp directory');

        $filesystem->replace($filesystem->getSystemTmpDir(), '"v1"');
    }

    public function test_append_to_commits_only_onto_the_version_it_read(): void
    {
        $calls = [];

        try {
            aws_s3_filesystem('bucket', S3ClientMother::conditional(
                ['CompleteMultipartUpload' => S3ClientMother::refusal(412, 'PreconditionFailed')],
                $calls,
            ))
                ->appendTo(path('aws-s3://f.txt'))
                ->append('tail')
                ->close();
            static::fail('Expected the changed file to be refused');
        } catch (FileChangedException) {
        }

        static::assertContains('CompleteMultipartUpload f.txt if-match="v1"', $calls);
        static::assertSame('AbortMultipartUpload f.txt', end($calls));
    }

    public function test_append_to_a_missing_key_refuses_a_key_that_appears(): void
    {
        $calls = [];

        try {
            aws_s3_filesystem('bucket', S3ClientMother::conditional([
                'HeadObject' => [404, []],
                'CompleteMultipartUpload' => S3ClientMother::refusal(412, 'PreconditionFailed'),
            ], $calls))
                ->appendTo(path('aws-s3://f.txt'))
                ->append('tail')
                ->close();
            static::fail('Expected the key that appeared to be refused');
        } catch (FileChangedException) {
        }

        static::assertContains('CompleteMultipartUpload f.txt if-none-match=*', $calls);
    }

    public function test_create_refuses_a_key_that_appears_as_an_existing_file(): void
    {
        $calls = [];

        $this->expectException(FileExistsException::class);

        aws_s3_filesystem('bucket', S3ClientMother::conditional(['CompleteMultipartUpload' => S3ClientMother::refusal(
            412,
            'PreconditionFailed',
        )], $calls))
            ->create(path('aws-s3://f.txt'))
            ->close();
    }

    #[TestWith([200])]
    #[TestWith([404])]
    public function test_append_to_on_an_undeclared_endpoint_commits_without_a_condition(int $headStatus): void
    {
        $calls = [];
        aws_s3_filesystem('bucket', S3ClientMother::conditional(
            ['HeadObject' => [$headStatus, ['content-length' => '3', 'etag' => '"v1"']]],
            $calls,
            endpoint: 'http://localhost:9000',
        ))
            ->appendTo(path('aws-s3://f.txt'))
            ->append('tail')
            ->close();

        static::assertSame('CompleteMultipartUpload f.txt', end($calls));
    }

    #[TestWith([1024, 'CopyObject', 412, 'PreconditionFailed'])]
    #[TestWith([1024, 'CopyObject', 404, 'NoSuchKey'])]
    #[TestWith([6291456, 'UploadPartCopy', 412, 'PreconditionFailed'])]
    #[TestWith([6291456, 'UploadPartCopy', 404, 'NoSuchKey'])]
    public function test_mv_of_a_source_that_changed_before_the_copy_keeps_both(
        int $size,
        string $copy,
        int $status,
        string $code,
    ): void {
        $calls = [];

        try {
            aws_s3_filesystem(
                'bucket',
                S3ClientMother::conditional([$copy => S3ClientMother::refusal($status, $code)], $calls, $size),
                aws_s3_filesystem_options()->withCopyPartSize(5 * 1024 * 1024),
            )->mv(path('aws-s3://src'), path('aws-s3://dst'));
            static::fail('Expected the changed source to fail the move');
        } catch (FileChangedException $e) {
            static::assertSame('File changed while it was moved: aws-s3://src', $e->getMessage());
        }

        static::assertContains($copy . ' dst x-amz-copy-source-if-match="v1"', $calls);
        static::assertSame([], preg_grep('/^DeleteObject/', $calls));
    }

    #[TestWith([1024, 412, 'PreconditionFailed'])]
    #[TestWith([6291456, 412, 'PreconditionFailed'])]
    #[TestWith([1024, 409, 'ConditionalRequestConflict'])]
    public function test_mv_of_a_source_that_changed_before_the_delete_removes_the_copy(
        int $size,
        int $status,
        string $code,
    ): void {
        $calls = [];

        try {
            aws_s3_filesystem(
                'bucket',
                S3ClientMother::conditional(
                    ['DeleteObject#1' => S3ClientMother::refusal($status, $code)],
                    $calls,
                    $size,
                ),
                aws_s3_filesystem_options()->withCopyPartSize(5 * 1024 * 1024),
            )->mv(path('aws-s3://src'), path('aws-s3://dst'));
            static::fail('Expected the changed source to fail the move');
        } catch (FileChangedException $e) {
            static::assertSame('File changed while it was moved: aws-s3://src', $e->getMessage());
        }

        static::assertSame(
            ['DeleteObject src if-match="v1"', 'DeleteObject dst if-match="copied"'],
            array_values(preg_grep('/^DeleteObject/', $calls) ?: []),
        );
    }

    #[TestWith([412, 'PreconditionFailed'])]
    #[TestWith([404, 'NoSuchKey'])]
    public function test_mv_keeps_a_target_that_another_writer_replaced(int $status, string $code): void
    {
        $calls = [];

        $this->expectException(FileChangedException::class);

        aws_s3_filesystem('bucket', S3ClientMother::conditional([
            'DeleteObject#1' => S3ClientMother::refusal(412, 'PreconditionFailed'),
            'DeleteObject#2' => S3ClientMother::refusal($status, $code),
        ], $calls))->mv(path('aws-s3://src'), path('aws-s3://dst'));
    }

    public function test_mv_rethrows_a_failed_removal_of_the_copy(): void
    {
        $calls = [];

        $this->expectException(ServerException::class);

        aws_s3_filesystem('bucket', S3ClientMother::conditional([
            'DeleteObject#1' => S3ClientMother::refusal(412, 'PreconditionFailed'),
            'DeleteObject#2' => S3ClientMother::refusal(500, 'InternalError'),
        ], $calls))->mv(path('aws-s3://src'), path('aws-s3://dst'));
    }

    public function test_mv_of_a_source_that_is_gone_before_the_delete_keeps_the_target(): void
    {
        $calls = [];

        static::assertTrue(aws_s3_filesystem('bucket', S3ClientMother::conditional(
            ['DeleteObject' => S3ClientMother::refusal(404, 'NoSuchKey')],
            $calls,
        ))->mv(path('aws-s3://src'), path('aws-s3://dst')));

        static::assertSame('DeleteObject src if-match="v1"', end($calls));
    }

    #[TestWith([412, 'PreconditionFailed'])]
    #[TestWith([409, 'ConditionalRequestConflict'])]
    public function test_mv_keeps_the_target_when_a_refused_delete_finds_no_source(int $status, string $code): void
    {
        $calls = [];

        static::assertTrue(aws_s3_filesystem('bucket', S3ClientMother::conditional([
            'DeleteObject' => S3ClientMother::refusal($status, $code),
            'HeadObject#2' => [404, []],
        ], $calls))->mv(path('aws-s3://src'), path('aws-s3://dst')));

        static::assertSame(
            [
                'HeadObject src',
                'CopyObject dst x-amz-copy-source-if-match="v1"',
                'DeleteObject src if-match="v1"',
                'HeadObject src',
            ],
            $calls,
        );
    }

    public function test_mv_keeps_both_when_the_delete_fails(): void
    {
        $calls = [];

        try {
            aws_s3_filesystem('bucket', S3ClientMother::conditional(['DeleteObject' => S3ClientMother::refusal(
                500,
                'InternalError',
            )], $calls))->mv(path('aws-s3://src'), path('aws-s3://dst'));
            static::fail('Expected the failed delete to fail the move');
        } catch (ServerException) {
        }

        static::assertSame('DeleteObject src if-match="v1"', end($calls));
    }

    public function test_mv_rethrows_a_refused_copy_of_an_unchanged_source(): void
    {
        $calls = [];

        $this->expectException(ClientException::class);

        aws_s3_filesystem('bucket', S3ClientMother::conditional(['CopyObject' => S3ClientMother::refusal(
            404,
            'NoSuchBucket',
        )], $calls))->mv(path('aws-s3://src'), path('aws-s3://dst'));
    }

    public function test_mv_on_an_undeclared_endpoint_deletes_without_a_condition(): void
    {
        $calls = [];
        aws_s3_filesystem('bucket', S3ClientMother::conditional([], $calls, endpoint: 'http://localhost:9000'))->mv(
            path('aws-s3://src'),
            path('aws-s3://dst'),
        );

        static::assertSame(
            ['HeadObject src', 'CopyObject dst x-amz-copy-source-if-match="v1"', 'DeleteObject src'],
            $calls,
        );
    }

    public function test_mv_rethrows_a_delete_in_a_missing_bucket(): void
    {
        $calls = [];

        $this->expectException(ClientException::class);

        aws_s3_filesystem('bucket', S3ClientMother::conditional(['DeleteObject' => S3ClientMother::refusal(
            404,
            'NoSuchBucket',
        )], $calls))->mv(path('aws-s3://src'), path('aws-s3://dst'));
    }
}
