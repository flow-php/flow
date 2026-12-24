<?php

declare(strict_types=1);

namespace Flow\Filesystem\Bridge\Azure\Tests\Unit;

use Closure;
use Flow\Azure\SDK\Exception\AzureException;
use Flow\Filesystem\Bridge\Azure\AzureBlobSourceStream;
use Flow\Filesystem\Bridge\Azure\Tests\Double\InMemoryBlobService;
use Flow\Filesystem\Exception\FileChangedException;
use Flow\Filesystem\Exception\RuntimeException;
use Flow\Filesystem\SourceStream;
use Flow\Filesystem\Tests\Context\ReadLinesContext;
use Generator;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\Attributes\DataProviderExternal;
use PHPUnit\Framework\Attributes\TestWith;
use PHPUnit\Framework\TestCase;

use function array_map;
use function Flow\Filesystem\DSL\path;
use function iterator_to_array;
use function str_repeat;
use function strlen;

final class AzureBlobSourceStreamTest extends TestCase
{
    /**
     * @return Generator<string, array{Closure(SourceStream): mixed}>
     */
    public static function reads(): Generator
    {
        yield 'content' => [static fn(SourceStream $stream): mixed => $stream->content()];
        yield 'read' => [static fn(SourceStream $stream): mixed => $stream->read(1, 0)];
        yield 'readLines' => [static fn(SourceStream $stream): mixed => iterator_to_array($stream->readLines())];
        yield 'size' => [static fn(SourceStream $stream): mixed => $stream->size()];
    }

    public function test_iterate_reads_many_chunks_from_one_ranged_request(): void
    {
        static::assertSame(
            [8192, 8192, 3616],
            array_map(
                strlen(...),
                iterator_to_array(
                    new AzureBlobSourceStream(
                        path('azure-blob://f.txt'),
                        new InMemoryBlobService(str_repeat('x', 20_000), maxReads: 1),
                    )->iterate(8192),
                    false,
                ),
            ),
        );
    }

    public function test_iterate_yields_the_content_in_pieces_of_the_requested_length(): void
    {
        static::assertSame(
            ['abc', 'def', 'gh'],
            iterator_to_array(
                new AzureBlobSourceStream(path('azure-blob://f.txt'), new InMemoryBlobService('abcdefgh'))->iterate(3),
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
            iterator_to_array(new AzureBlobSourceStream(
                path('azure-blob://f.txt'),
                new InMemoryBlobService($content),
            )->readLines($separator, $length)),
        );
    }

    public function test_read_lines_stops_when_a_read_returns_no_bytes(): void
    {
        static::assertSame(
            [],
            iterator_to_array(
                new AzureBlobSourceStream(path('azure-blob://f.txt'), new InMemoryBlobService('', 5, 3))->readLines(),
            ),
        );
    }

    #[TestWith(['abcdef', 6])]
    #[TestWith(['abcdef', 7])]
    #[TestWith(['', 0])]
    public function test_a_read_that_starts_at_or_after_the_end_returns_an_empty_string(
        string $content,
        int $offset,
    ): void {
        $service = new InMemoryBlobService($content);
        $service->failOn('getBlob#1', 416);

        static::assertSame('', new AzureBlobSourceStream(path('azure-blob://f.txt'), $service)->read(10, $offset));
    }

    public function test_a_negative_offset_before_the_start_reads_from_the_start(): void
    {
        static::assertSame('01234', new AzureBlobSourceStream(
            path('azure-blob://f.txt'),
            new InMemoryBlobService('0123456789'),
        )->read(5, -20));
    }

    public function test_iterate_refuses_a_blob_that_changes_between_two_ranges(): void
    {
        $service = new InMemoryBlobService(str_repeat('a', (9 * 1024 * 1024) + 1));
        $service->changeBefore('getBlob#2', 'f.txt', str_repeat('b', (9 * 1024 * 1024) + 1));

        $this->expectException(FileChangedException::class);

        iterator_to_array(new AzureBlobSourceStream(path('azure-blob://f.txt'), $service)->iterate(1024 * 1024), false);
    }

    /**
     * @param Closure(SourceStream): mixed $read
     */
    #[DataProvider('reads')]
    public function test_a_read_after_a_change_is_refused(Closure $read): void
    {
        $service = new InMemoryBlobService('first');
        $stream = new AzureBlobSourceStream(path('azure-blob://f.txt'), $service);
        $stream->content();
        $service->putBlockBlob('f.txt', 'other', 5);

        $this->expectException(FileChangedException::class);

        $read($stream);
    }

    /**
     * @param Closure(SourceStream): mixed $read
     */
    #[DataProvider('reads')]
    public function test_a_read_after_a_removal_is_refused(Closure $read): void
    {
        $service = new InMemoryBlobService('first');
        $stream = new AzureBlobSourceStream(path('azure-blob://f.txt'), $service);
        $stream->content();
        $service->deleteBlob('f.txt');

        $this->expectException(FileChangedException::class);

        $read($stream);
    }

    /**
     * @param Closure(SourceStream): mixed $read
     */
    #[DataProvider('reads')]
    public function test_the_version_belongs_to_the_first_read(Closure $read): void
    {
        $service = new InMemoryBlobService('first');
        $version = new AzureBlobSourceStream(path('azure-blob://f.txt'), $service)->version();
        $stream = new AzureBlobSourceStream(path('azure-blob://f.txt'), $service);
        $read($stream);
        $service->putBlockBlob('f.txt', 'other', 5);

        static::assertSame($version, $stream->version());
    }

    public function test_reads_without_an_etag_pin_nothing(): void
    {
        $service = new InMemoryBlobService('first', withEtags: false);
        $stream = new AzureBlobSourceStream(path('azure-blob://f.txt'), $service);
        $stream->content();
        $service->putBlockBlob('f.txt', 'other', 5);

        static::assertSame('other', $stream->content());

        $this->expectException(RuntimeException::class);
        $this->expectExceptionMessageIsOrContains('has no version, Azure sent no ETag');

        $stream->version();
    }

    public function test_a_missing_blob_that_was_not_read_has_no_size_and_no_version(): void
    {
        $stream = new AzureBlobSourceStream(path('azure-blob://missing.txt'), new InMemoryBlobService(''));

        static::assertNull($stream->size());

        $this->expectException(RuntimeException::class);
        $this->expectExceptionMessageIsOrContains('has no version, it does not exist');

        $stream->version();
    }

    public function test_the_first_read_of_a_missing_blob_stays_an_azure_exception(): void
    {
        $this->expectException(AzureException::class);

        new AzureBlobSourceStream(path('azure-blob://missing.txt'), new InMemoryBlobService(''))->content();
    }

    public function test_the_first_ranged_read_of_a_missing_blob_stays_an_azure_exception(): void
    {
        $this->expectException(AzureException::class);

        new AzureBlobSourceStream(path('azure-blob://missing.txt'), new InMemoryBlobService(''))->read(1, 0);
    }

    public function test_a_failure_other_than_a_change_is_rethrown(): void
    {
        $service = new InMemoryBlobService('first');
        $service->failOn('getBlob#2', 500);
        $stream = new AzureBlobSourceStream(path('azure-blob://f.txt'), $service);
        $stream->content();

        $this->expectException(AzureException::class);

        $stream->content();
    }
}
