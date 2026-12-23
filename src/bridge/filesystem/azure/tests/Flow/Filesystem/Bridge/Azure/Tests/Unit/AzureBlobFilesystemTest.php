<?php

declare(strict_types=1);

namespace Flow\Filesystem\Bridge\Azure\Tests\Unit;

use Flow\Azure\SDK\BlobServiceInterface;
use Flow\Azure\SDK\Exception\AzureException;
use Flow\Filesystem\Bridge\Azure\AzureBlobFilesystem;
use Flow\Filesystem\Bridge\Azure\Tests\Double\InMemoryBlobService;
use Flow\Filesystem\Bridge\Azure\Tests\Mother\BlobServiceMother;
use Flow\Filesystem\Exception\FileChangedException;
use Flow\Filesystem\Exception\InvalidSchemeException;
use Flow\Filesystem\Exception\RuntimeException;
use Flow\Types\Exception\InvalidArgumentException;
use PHPUnit\Framework\Attributes\TestWith;
use PHPUnit\Framework\TestCase;

use function array_fill;
use function array_map;
use function Flow\Filesystem\Bridge\Azure\DSL\azure_filesystem;
use function Flow\Filesystem\Bridge\Azure\DSL\azure_filesystem_options;
use function Flow\Filesystem\DSL\path;
use function in_array;
use function iterator_to_array;
use function range;

final class AzureBlobFilesystemTest extends TestCase
{
    public function test_append_to_rejects_mismatched_scheme(): void
    {
        $this->expectException(InvalidSchemeException::class);
        $this->expectExceptionMessageIsOrContains(
            'Scheme "file://" is not supported by this protocol. Expected scheme is "azure-blob://"',
        );

        azure_filesystem($this->createStub(BlobServiceInterface::class))->appendTo(path('file:///var/foo.txt'));
    }

    public function test_list_rejects_mismatched_scheme(): void
    {
        $this->expectException(InvalidSchemeException::class);

        iterator_to_array(
            azure_filesystem($this->createStub(BlobServiceInterface::class))->list(path('file:///var/foo.txt')),
        );
    }

    public function test_mv_rejects_mismatched_destination_scheme(): void
    {
        $this->expectException(InvalidSchemeException::class);

        azure_filesystem($this->createStub(BlobServiceInterface::class))->mv(
            path('azure-blob://var/a.txt'),
            path('file:///var/b.txt'),
        );
    }

    public function test_mv_rejects_mismatched_source_scheme(): void
    {
        $this->expectException(InvalidSchemeException::class);

        azure_filesystem($this->createStub(BlobServiceInterface::class))->mv(
            path('file:///var/a.txt'),
            path('azure-blob://var/b.txt'),
        );
    }

    public function test_read_from_rejects_mismatched_scheme(): void
    {
        $this->expectException(InvalidSchemeException::class);

        azure_filesystem($this->createStub(BlobServiceInterface::class))->readFrom(path('file:///var/foo.txt'));
    }

    public function test_rm_rejects_mismatched_scheme(): void
    {
        $this->expectException(InvalidSchemeException::class);

        azure_filesystem($this->createStub(BlobServiceInterface::class))->rm(path('file:///var/foo.txt'));
    }

    public function test_status_rejects_mismatched_scheme(): void
    {
        $this->expectException(InvalidSchemeException::class);

        azure_filesystem($this->createStub(BlobServiceInterface::class))->status(path('file:///var/foo.txt'));
    }

    public function test_supports_only_its_own_scheme(): void
    {
        $filesystem = azure_filesystem($this->createStub(BlobServiceInterface::class));

        static::assertTrue($filesystem->supports(path('azure-blob://container/orders.csv')));
        static::assertFalse($filesystem->supports(path('file:///var/foo.txt')));
    }

    public function test_write_to_rejects_mismatched_scheme(): void
    {
        $this->expectException(InvalidSchemeException::class);

        azure_filesystem($this->createStub(BlobServiceInterface::class))->writeTo(path('file:///var/foo.txt'));
    }

    public function test_a_configured_filesystem_round_trips_its_configuration(): void
    {
        $filesystem = azure_filesystem([
            'account_name' => 'a',
            'container' => 'c',
            'shared_key' => 'c2VjcmV0',
        ], protocol: 'blobs');
        $configuration = $filesystem->normalize();

        static::assertNotNull($configuration);
        static::assertSame('blobs', $configuration['protocol']);
        static::assertSame('c', $configuration['blob_service']['container']);
        static::assertSame($configuration, AzureBlobFilesystem::fromArray($configuration)->normalize());
    }

    public function test_a_filesystem_over_a_live_service_has_no_configuration(): void
    {
        static::assertNull(azure_filesystem($this->createStub(BlobServiceInterface::class))->normalize());
    }

    public function test_a_configuration_without_a_protocol_is_refused(): void
    {
        $this->expectException(InvalidArgumentException::class);

        AzureBlobFilesystem::fromArray(['blob_service' => [], 'options' => []]);
    }

    public function test_mv_never_deletes_the_source_of_a_copy_that_is_not_finished(): void
    {
        $calls = [];

        try {
            azure_filesystem(BlobServiceMother::answering([
                'GetBlobProperties' => [200, ['Content-Length' => '12']],
                'CopyBlob' => [202, ['x-ms-copy-status' => 'pending']],
                'DeleteBlob' => [202, []],
            ], $calls), azure_filesystem_options()->withCopyPartSize(5 * 1024 * 1024))->mv(
                path('azure-blob://a.txt'),
                path('azure-blob://b.txt'),
            );

            static::fail('mv() of a pending copy must throw');
        } catch (AzureException) {
        }

        static::assertFalse(in_array('DeleteBlob', $calls, true));
    }

    public function test_mv_above_copy_part_size_copies_ranged_blocks_then_commits_then_deletes(): void
    {
        $calls = [];

        azure_filesystem(BlobServiceMother::answering([
            'GetBlobProperties' => [200, ['Content-Length' => '12582912']],
            'PutBlockFromUrl' => [201, []],
            'PutBlockList' => [201, ['ETag' => '"1"']],
            'DeleteBlob' => [202, []],
        ], $calls), azure_filesystem_options()->withCopyPartSize(5 * 1024 * 1024))->mv(
            path('azure-blob://a.txt'),
            path('azure-blob://b.txt'),
        );

        static::assertSame(
            [
                'GetBlobProperties',
                'PutBlockFromUrl bytes=0-5242879',
                'PutBlockFromUrl bytes=5242880-10485759',
                'PutBlockFromUrl bytes=10485760-12582911',
                'PutBlockList',
                'DeleteBlob',
            ],
            $calls,
        );
    }

    public function test_mv_keeps_the_source_when_a_block_fails(): void
    {
        $calls = [];

        try {
            azure_filesystem(BlobServiceMother::answering([
                'GetBlobProperties' => [200, ['Content-Length' => '12582912']],
                'PutBlockFromUrl' => [201, []],
                'PutBlockFromUrl#2' => [500, []],
                'PutBlockList' => [201, ['ETag' => '"1"']],
                'DeleteBlob' => [202, []],
            ], $calls), azure_filesystem_options()->withCopyPartSize(5 * 1024 * 1024))->mv(
                path('azure-blob://a.txt'),
                path('azure-blob://b.txt'),
            );

            static::fail('mv() with a failed block must throw');
        } catch (AzureException) {
        }

        static::assertSame(
            ['GetBlobProperties', 'PutBlockFromUrl bytes=0-5242879', 'PutBlockFromUrl bytes=5242880-10485759'],
            $calls,
        );
    }

    public function test_mv_in_blocks_carries_the_source_properties(): void
    {
        $calls = [];
        $putBlockListHeaders = [];

        azure_filesystem(
            BlobServiceMother::answering(
                [
                    'GetBlobProperties' => [
                        200,
                        [
                            'Content-Length' => '12582912',
                            'Content-Type' => 'text/csv',
                            'Content-Encoding' => 'gzip',
                            'Content-Language' => 'pl',
                            'Cache-Control' => 'no-cache',
                            'Content-Disposition' => 'attachment',
                            'x-ms-meta-origin' => 'probe',
                        ],
                    ],
                    'PutBlockFromUrl' => [201, []],
                    'PutBlockList' => [201, ['ETag' => '"1"']],
                    'DeleteBlob' => [202, []],
                ],
                $calls,
                $putBlockListHeaders,
            ),
            azure_filesystem_options()->withCopyPartSize(5 * 1024 * 1024),
        )->mv(path('azure-blob://a.txt'), path('azure-blob://b.txt'));

        static::assertCount(1, $putBlockListHeaders);
        static::assertSame('text/csv', $putBlockListHeaders[0]['x-ms-blob-content-type'] ?? null);
        static::assertSame('gzip', $putBlockListHeaders[0]['x-ms-blob-content-encoding'] ?? null);
        static::assertSame('pl', $putBlockListHeaders[0]['x-ms-blob-content-language'] ?? null);
        static::assertSame('no-cache', $putBlockListHeaders[0]['x-ms-blob-cache-control'] ?? null);
        static::assertSame('attachment', $putBlockListHeaders[0]['x-ms-blob-content-disposition'] ?? null);
        static::assertSame('probe', $putBlockListHeaders[0]['x-ms-meta-origin'] ?? null);
    }

    public function test_mv_to_the_same_path_sends_no_request(): void
    {
        $calls = [];

        static::assertTrue(azure_filesystem(
            BlobServiceMother::answering([], $calls),
            azure_filesystem_options()->withCopyPartSize(5 * 1024 * 1024),
        )->mv(path('azure-blob://a.txt'), path('azure-blob://a.txt')));
        static::assertSame([], $calls);
    }

    public function test_mv_of_a_missing_source_copies_nothing(): void
    {
        $calls = [];

        try {
            azure_filesystem(BlobServiceMother::answering([
                'GetBlobProperties' => [404, []],
            ], $calls), azure_filesystem_options()->withCopyPartSize(5 * 1024 * 1024))->mv(
                path('azure-blob://missing.txt'),
                path('azure-blob://b.txt'),
            );

            static::fail('mv() of a missing source must throw');
        } catch (RuntimeException $exception) {
            static::assertSame(
                'Cannot move "azure-blob://missing.txt" to "azure-blob://b.txt", because "azure-blob://missing.txt" does not exist',
                $exception->getMessage(),
            );
        }

        static::assertSame(['GetBlobProperties'], $calls);
    }

    public function test_rm_of_a_file_rethrows_a_refused_delete(): void
    {
        $calls = [];

        try {
            azure_filesystem(BlobServiceMother::answering([
                'DeleteBlob' => [403, ['x-ms-error-code' => 'AuthorizationFailure']],
                'ListBlobs' => [200, [], BlobServiceMother::listing()],
            ], $calls))->rm(path('azure-blob://a.txt'));

            static::fail('rm() of a refused delete must throw');
        } catch (AzureException) {
        }

        static::assertSame(['DeleteBlob'], $calls);
    }

    public function test_rm_of_a_directory_sends_one_batch(): void
    {
        $calls = [];

        static::assertTrue(azure_filesystem(BlobServiceMother::answering([
            'DeleteBlob#1' => [404, ['x-ms-error-code' => 'BlobNotFound']],
            'DeleteBlob' => [202, []],
            'ListBlobs' => [200, [], BlobServiceMother::listing('dir/a.txt', 'dir/b.txt', 'dir/c.txt')],
            'BlobBatch' => [
                202,
                ['Content-Type' => 'multipart/mixed; boundary=batchresponse_test'],
                BlobServiceMother::batchAnswer(202, 202, 202),
            ],
        ], $calls))->rm(path('azure-blob://dir')));

        static::assertSame(['DeleteBlob', 'ListBlobs', 'BlobBatch'], $calls);
    }

    public function test_rm_of_a_pattern_sends_one_batch_per_256_blobs(): void
    {
        $calls = [];

        static::assertTrue(azure_filesystem(BlobServiceMother::answering([
            'DeleteBlob' => [202, []],
            'ListBlobs' => [
                200,
                [],
                BlobServiceMother::listing(...array_map(
                    static fn(int $index): string => "dir/{$index}.csv",
                    range(0, 256),
                )),
            ],
            'BlobBatch#1' => [
                202,
                ['Content-Type' => 'multipart/mixed; boundary=batchresponse_test'],
                BlobServiceMother::batchAnswer(...array_fill(0, 256, 202)),
            ],
            'BlobBatch#2' => [
                202,
                ['Content-Type' => 'multipart/mixed; boundary=batchresponse_test'],
                BlobServiceMother::batchAnswer(202),
            ],
        ], $calls))->rm(path('azure-blob://dir/*.csv')));

        static::assertSame(['ListBlobs', 'BlobBatch', 'BlobBatch'], $calls);
    }

    public function test_rm_without_bulk_delete_sends_one_delete_blob_per_blob(): void
    {
        $calls = [];

        static::assertTrue(azure_filesystem(BlobServiceMother::answering([
            'DeleteBlob#1' => [404, ['x-ms-error-code' => 'BlobNotFound']],
            'DeleteBlob' => [202, []],
            'ListBlobs' => [200, [], BlobServiceMother::listing('dir/a.txt', 'dir/b.txt', 'dir/c.txt')],
            'BlobBatch' => [
                202,
                ['Content-Type' => 'multipart/mixed; boundary=batchresponse_test'],
                BlobServiceMother::batchAnswer(202, 202, 202),
            ],
        ], $calls), azure_filesystem_options()->withBulkDelete(false))->rm(path('azure-blob://dir')));

        static::assertSame(['DeleteBlob', 'ListBlobs', 'DeleteBlob', 'DeleteBlob', 'DeleteBlob'], $calls);
    }

    public function test_rm_counts_a_missing_blob_of_a_batch_as_deleted(): void
    {
        $calls = [];

        static::assertTrue(azure_filesystem(BlobServiceMother::answering([
            'ListBlobs' => [200, [], BlobServiceMother::listing('dir/a.csv', 'dir/b.csv')],
            'BlobBatch' => [
                202,
                ['Content-Type' => 'multipart/mixed; boundary=batchresponse_test'],
                BlobServiceMother::batchAnswer(202, 404),
            ],
        ], $calls))->rm(path('azure-blob://dir/*.csv')));
    }

    public function test_rm_of_a_non_empty_directory_without_recursion_sends_no_batch(): void
    {
        $calls = [];

        try {
            azure_filesystem(BlobServiceMother::answering([
                'DeleteBlob' => [404, ['x-ms-error-code' => 'BlobNotFound']],
                'ListBlobs' => [200, [], BlobServiceMother::listing('dir/a.txt')],
            ], $calls))->rm(path('azure-blob://dir'), recursive: false);

            static::fail('rm() of a non-empty directory without recursion must throw');
        } catch (RuntimeException $exception) {
            static::assertSame('Directory azure-blob://dir was not removed: it is not empty', $exception->getMessage());
        }

        static::assertSame(['DeleteBlob', 'ListBlobs'], $calls);
    }

    public function test_rm_of_refused_blobs_throws_before_the_next_batch(): void
    {
        $calls = [];

        try {
            azure_filesystem(BlobServiceMother::answering([
                'ListBlobs' => [
                    200,
                    [],
                    BlobServiceMother::listing(...array_map(
                        static fn(int $index): string => "dir/{$index}.csv",
                        range(0, 256),
                    )),
                ],
                'BlobBatch' => [
                    202,
                    ['Content-Type' => 'multipart/mixed; boundary=batchresponse_test'],
                    BlobServiceMother::batchAnswer(202, 403, 403, ...array_fill(0, 253, 202)),
                ],
            ], $calls))->rm(path('azure-blob://dir/*.csv'));

            static::fail('rm() of refused blobs must throw');
        } catch (RuntimeException $exception) {
            static::assertSame(
                '2 of 256 paths were not removed, the first is azure-blob://dir/1.csv: AuthorizationFailure',
                $exception->getMessage(),
            );
            static::assertInstanceOf(AzureException::class, $exception->getPrevious());
        }

        static::assertSame(['ListBlobs', 'BlobBatch'], $calls);
    }

    public function test_rm_rethrows_a_refused_batch_request(): void
    {
        $calls = [];

        try {
            azure_filesystem(BlobServiceMother::answering([
                'DeleteBlob' => [404, ['x-ms-error-code' => 'BlobNotFound']],
                'ListBlobs' => [200, [], BlobServiceMother::listing('dir/a.txt', 'dir/b.txt')],
                'BlobBatch' => [403, ['x-ms-error-code' => 'AuthorizationFailure']],
            ], $calls))->rm(path('azure-blob://dir'));

            static::fail('rm() of a refused batch request must throw');
        } catch (AzureException) {
        }

        static::assertSame(['DeleteBlob', 'ListBlobs', 'BlobBatch'], $calls);
    }

    public function test_rm_names_the_longest_matching_blob_of_a_refused_batch(): void
    {
        $calls = [];

        try {
            azure_filesystem(BlobServiceMother::answering([
                'ListBlobs' => [200, [], BlobServiceMother::listing('b.csv', 'a/b.csv')],
                'BlobBatch' => [
                    202,
                    ['Content-Type' => 'multipart/mixed; boundary=batchresponse_test'],
                    BlobServiceMother::batchAnswer(202, 403),
                ],
            ], $calls))->rm(path('azure-blob://**/*.csv'));

            static::fail('rm() of a refused blob must throw');
        } catch (RuntimeException $exception) {
            static::assertSame(
                '1 of 2 paths were not removed, the first is azure-blob://a/b.csv: AuthorizationFailure',
                $exception->getMessage(),
            );
        }
    }

    /**
     * @param int<1, max> $copyPartSize
     */
    #[TestWith([100])]
    #[TestWith([4])]
    public function test_mv_keeps_a_source_that_changes_before_the_delete(int $copyPartSize): void
    {
        $service = new InMemoryBlobService('aaaaaaaa');
        $service->changeBefore('deleteBlob#1', 'f.txt', 'bbbbbbbb');

        try {
            azure_filesystem($service, azure_filesystem_options()->withCopyPartSize($copyPartSize))->mv(
                path('azure-blob://f.txt'),
                path('azure-blob://b.txt'),
            );
            static::fail('Expected the changed source to be refused');
        } catch (FileChangedException) {
        }

        static::assertSame('bbbbbbbb', $service->blob('f.txt'));
        static::assertNull($service->blob('b.txt'));
    }

    public function test_mv_refuses_a_source_that_changes_between_two_blocks(): void
    {
        $service = new InMemoryBlobService('aaaaaaaa');
        $service->changeBefore('putBlockBlobBlockFromBlob#2', 'f.txt', 'bbbbbbbb');

        try {
            azure_filesystem($service, azure_filesystem_options()->withCopyPartSize(4))->mv(
                path('azure-blob://f.txt'),
                path('azure-blob://b.txt'),
            );
            static::fail('Expected the changed source to be refused');
        } catch (FileChangedException) {
        }

        static::assertSame('bbbbbbbb', $service->blob('f.txt'));
        static::assertNull($service->blob('b.txt'));
    }

    public function test_replace_rejects_mismatched_scheme(): void
    {
        $this->expectException(InvalidSchemeException::class);

        azure_filesystem($this->createStub(BlobServiceInterface::class))->replace(path('file:///var/foo.txt'), '"1"');
    }

    public function test_replace_rejects_the_system_tmp_directory(): void
    {
        $filesystem = azure_filesystem($this->createStub(BlobServiceInterface::class));

        $this->expectException(RuntimeException::class);
        $this->expectExceptionMessageIsOrContains('Cannot write to system tmp directory');

        $filesystem->replace($filesystem->getSystemTmpDir(), '"1"');
    }

    public function test_mv_refuses_a_source_that_changes_before_the_copy(): void
    {
        $service = new InMemoryBlobService('aaaaaaaa');
        $service->changeBefore('copyBlob#1', 'f.txt', 'bbbbbbbb');

        try {
            azure_filesystem($service)->mv(path('azure-blob://f.txt'), path('azure-blob://b.txt'));
            static::fail('Expected the changed source to be refused');
        } catch (FileChangedException) {
        }

        static::assertSame('bbbbbbbb', $service->blob('f.txt'));
        static::assertNull($service->blob('b.txt'));
    }

    public function test_mv_keeps_the_target_when_the_delete_does_not_find_the_source(): void
    {
        $service = new InMemoryBlobService('aaaaaaaa');
        $service->changeBefore('deleteBlob#1', 'f.txt', null);

        static::assertTrue(azure_filesystem($service)->mv(path('azure-blob://f.txt'), path('azure-blob://b.txt')));
        static::assertSame('aaaaaaaa', $service->blob('b.txt'));
    }

    #[TestWith(['theirs'])]
    #[TestWith([null])]
    public function test_mv_never_removes_a_target_that_a_second_writer_changed(?string $target): void
    {
        $service = new InMemoryBlobService('aaaaaaaa');
        $service->changeBefore('deleteBlob#1', 'f.txt', 'bbbbbbbb');
        $service->changeBefore('deleteBlob#2', 'b.txt', $target);

        try {
            azure_filesystem($service)->mv(path('azure-blob://f.txt'), path('azure-blob://b.txt'));
            static::fail('Expected the changed source to be refused');
        } catch (FileChangedException) {
        }

        static::assertSame('bbbbbbbb', $service->blob('f.txt'));
        static::assertSame($target, $service->blob('b.txt'));
    }

    public function test_mv_rethrows_another_delete_error_and_keeps_the_target(): void
    {
        $service = new InMemoryBlobService('aaaaaaaa');
        $service->failOn('deleteBlob#1', 500);

        try {
            azure_filesystem($service)->mv(path('azure-blob://f.txt'), path('azure-blob://b.txt'));
            static::fail('Expected the failed delete to be rethrown');
        } catch (AzureException $e) {
            static::assertSame(500, $e->response->getStatusCode());
        }

        static::assertSame('aaaaaaaa', $service->blob('b.txt'));
    }

    public function test_mv_rethrows_a_failed_removal_of_the_copied_target(): void
    {
        $service = new InMemoryBlobService('aaaaaaaa');
        $service->changeBefore('deleteBlob#1', 'f.txt', 'bbbbbbbb');
        $service->failOn('deleteBlob#2', 500);

        $this->expectException(AzureException::class);

        azure_filesystem($service)->mv(path('azure-blob://f.txt'), path('azure-blob://b.txt'));
    }

    public function test_mv_of_a_source_without_an_etag_sends_no_condition(): void
    {
        $service = new InMemoryBlobService('aaaaaaaa', withEtags: false);
        $service->changeBefore('deleteBlob#1', 'f.txt', 'bbbbbbbb');

        static::assertTrue(azure_filesystem($service)->mv(path('azure-blob://f.txt'), path('azure-blob://b.txt')));
        static::assertNull($service->blob('f.txt'));
    }

    public function test_mv_of_a_source_without_an_etag_rethrows_a_412(): void
    {
        $service = new InMemoryBlobService('aaaaaaaa', withEtags: false);
        $service->failOn('deleteBlob#1', 412);

        $this->expectException(AzureException::class);

        azure_filesystem($service)->mv(path('azure-blob://f.txt'), path('azure-blob://b.txt'));
    }

    /**
     * @param int<1, max> $copyPartSize
     */
    #[TestWith([100])]
    #[TestWith([4])]
    public function test_mv_refuses_a_source_that_is_removed_during_the_copy(int $copyPartSize): void
    {
        $service = new InMemoryBlobService('aaaaaaaa');
        $service->changeBefore('copyBlob#1', 'f.txt', null);
        $service->changeBefore('putBlockBlobBlockFromBlob#2', 'f.txt', null);

        try {
            azure_filesystem($service, azure_filesystem_options()->withCopyPartSize($copyPartSize))->mv(
                path('azure-blob://f.txt'),
                path('azure-blob://b.txt'),
            );
            static::fail('Expected the removed source to be refused');
        } catch (FileChangedException) {
        }

        static::assertNull($service->blob('b.txt'));
    }

    public function test_mv_in_a_missing_container_stays_an_azure_exception(): void
    {
        $calls = [];

        $this->expectException(AzureException::class);

        azure_filesystem(BlobServiceMother::answering([
            'GetBlobProperties' => [200, ['Content-Length' => '12', 'ETag' => '"1"']],
            'CopyBlob' => [404, ['x-ms-error-code' => 'ContainerNotFound']],
        ], $calls))->mv(path('azure-blob://a.txt'), path('azure-blob://b.txt'));
    }

    public function test_mv_rethrows_a_delete_in_a_missing_container(): void
    {
        $calls = [];

        $this->expectException(AzureException::class);

        azure_filesystem(BlobServiceMother::answering([
            'GetBlobProperties' => [200, ['Content-Length' => '12', 'ETag' => '"1"']],
            'CopyBlob' => [202, ['x-ms-copy-status' => 'success', 'ETag' => '"2"']],
            'DeleteBlob' => [404, ['x-ms-error-code' => 'ContainerNotFound']],
        ], $calls))->mv(path('azure-blob://a.txt'), path('azure-blob://b.txt'));
    }
}
