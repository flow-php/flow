<?php

declare(strict_types=1);

namespace Flow\Filesystem\Bridge\Azure\Tests\Unit;

use Flow\Filesystem\Bridge\Azure\AzureBlobSourceStream;
use Flow\Filesystem\Bridge\Azure\Tests\Double\InMemoryBlobService;
use Flow\Filesystem\Tests\Context\ReadLinesContext;
use PHPUnit\Framework\Attributes\DataProviderExternal;
use PHPUnit\Framework\TestCase;

use function array_map;
use function Flow\Filesystem\DSL\path;
use function iterator_to_array;
use function str_repeat;
use function strlen;

final class AzureBlobSourceStreamTest extends TestCase
{
    public function test_iterate_reads_many_chunks_from_one_ranged_request(): void
    {
        static::assertSame(
            [8192, 8192, 3616],
            array_map(
                strlen(...),
                iterator_to_array(
                    (new AzureBlobSourceStream(
                        path('azure-blob://f.bin'),
                        new InMemoryBlobService(str_repeat('x', 20_000), maxReads: 1),
                    ))->iterate(8192),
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
                (new AzureBlobSourceStream(path('azure-blob://f.txt'), new InMemoryBlobService('abcdefgh')))->iterate(
                    3,
                ),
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
            iterator_to_array((new AzureBlobSourceStream(
                path('azure-blob://f.txt'),
                new InMemoryBlobService($content),
            ))->readLines($separator, $length)),
        );
    }

    public function test_read_lines_stops_when_a_read_returns_no_bytes(): void
    {
        static::assertSame(
            [],
            iterator_to_array(
                (new AzureBlobSourceStream(path('azure-blob://f.txt'), new InMemoryBlobService('', 5, 3)))->readLines(),
            ),
        );
    }
}
