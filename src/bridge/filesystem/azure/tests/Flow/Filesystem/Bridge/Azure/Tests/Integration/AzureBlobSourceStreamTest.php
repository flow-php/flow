<?php

declare(strict_types=1);

namespace Flow\Filesystem\Bridge\Azure\Tests\Integration;

use Closure;
use Flow\Azure\SDK\BlobService\PutBlockBlob\PutBlockBlobOptions;
use Flow\Filesystem\SourceStream;
use Generator;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\Attributes\TestWith;

use function array_map;
use function bin2hex;
use function Flow\Filesystem\Bridge\Azure\DSL\azure_filesystem;
use function Flow\Filesystem\DSL\path;
use function gzencode;
use function implode;
use function iterator_to_array;
use function md5;
use function range;
use function strlen;
use function substr;

final class AzureBlobSourceStreamTest extends AzureBlobServiceTestCase
{
    /**
     * @return Generator<string, array{Closure(SourceStream): string, int, null|int}>
     */
    public static function reads(): Generator
    {
        yield 'content' => [static fn(SourceStream $stream): string => $stream->content(), 0, null];
        yield 'range at the start' => [static fn(SourceStream $stream): string => $stream->read(100, 0), 0, 100];
        yield 'range in the middle' => [static fn(SourceStream $stream): string => $stream->read(100, 50), 50, 100];
        yield 'iterate' => [
            static fn(SourceStream $stream): string => implode('', iterator_to_array($stream->iterate(100))),
            0,
            null,
        ];
        yield 'lines' => [
            static fn(SourceStream $stream): string => implode("\n", iterator_to_array($stream->readLines())),
            0,
            null,
        ];
    }

    public static function line_lengths(): Generator
    {
        yield [1];
        yield [7];
        yield [10];
        yield [20];
        yield [30];
        yield [40];
        yield [1024];
    }

    /**
     * @param Closure(SourceStream): string $read
     */
    #[DataProvider('reads')]
    public function test_a_blob_with_a_content_encoding_is_read_as_it_is_stored(
        Closure $read,
        int $offset,
        ?int $length,
    ): void {
        $stored = (string) gzencode(implode("\n", array_map(
            static fn(int $row): string => md5((string) $row),
            range(1, 100),
        )));
        $this->blobService('flow-php')->putBlockBlob(
            'data.csv.gz',
            $stored,
            strlen($stored),
            new PutBlockBlobOptions()->withContentEncoding('gzip'),
        );

        $stream = azure_filesystem($this->blobService('flow-php'))->readFrom(path('azure-blob://data.csv.gz'));

        static::assertSame(strlen($stored), $stream->size());
        static::assertSame(bin2hex(substr($stored, $offset, $length)), bin2hex($read($stream)));
    }

    public function test_iterating_through_blob(): void
    {
        $content = <<<'TEXT'
            This is some
            multi line file
            that we are storing on azure blob
            TEXT;
        $this->givenFileExists('flow-php', 'file.txt', $content);

        $stream = azure_filesystem($this->blobService('flow-php'))->readFrom(path('azure-blob://file.txt'));

        static::assertSame($content, implode('', iterator_to_array($stream->iterate())));

        $stream->close();
    }

    public function test_reading_from_blob_by_limit_and_offset(): void
    {
        $content = <<<'TEXT'
            This is some
            multi line file
            that we are storing on azure blob
            TEXT;
        $this->givenFileExists('flow-php', 'file.txt', $content);

        $stream = azure_filesystem($this->blobService('flow-php'))->readFrom(path('azure-blob://file.txt'));

        static::assertSame($content, $stream->content());

        static::assertSame('This is some', $stream->read(12, 0));
        static::assertSame(12, strlen($stream->read(12, 0)));
        static::assertSame('multi line file', $stream->read(15, 13));
        static::assertSame(15, strlen($stream->read(15, 13)));
        static::assertSame('that we are storing on azure blob', $stream->read(33, 29));
        static::assertSame(33, strlen($stream->read(33, 29)));

        $stream->close();
    }

    #[TestWith(['abcdef', 6])]
    #[TestWith(['abcdef', 7])]
    #[TestWith(['', 0])]
    public function test_a_read_that_starts_at_or_after_the_end_returns_an_empty_string(
        string $content,
        int $offset,
    ): void {
        $this->givenFileExists('flow-php', 'file.txt', $content);

        static::assertSame('', azure_filesystem($this->blobService('flow-php'))
            ->readFrom(path('azure-blob://file.txt'))
            ->read(10, $offset));
    }

    /**
     * @param int<1, max> $length
     */
    #[TestWith([5, -3, '789'])]
    #[TestWith([5, -20, '01234'])]
    public function test_a_negative_offset_reads_from_the_end(int $length, int $offset, string $expected): void
    {
        $this->givenFileExists('flow-php', 'file.txt', '0123456789');

        static::assertSame($expected, azure_filesystem($this->blobService('flow-php'))
            ->readFrom(path('azure-blob://file.txt'))
            ->read($length, $offset));
    }

    #[DataProvider('line_lengths')]
    public function test_reading_lines_from_blob(int $lineLength): void
    {
        $content = <<<'TEXT'
            This is some
            multi line file
            that we are storing on azure blob
            TEXT;
        $this->givenFileExists('flow-php', 'file.txt', $content);

        $stream = azure_filesystem($this->blobService('flow-php'))->readFrom(path('azure-blob://file.txt'));

        static::assertSame($content, $stream->content());

        $lines = $stream->readLines(length: $lineLength > 0 ? $lineLength : null);
        static::assertSame('This is some', $lines->current());
        $lines->next();
        static::assertSame('multi line file', $lines->current());
        $lines->next();
        static::assertSame('that we are storing on azure blob', $lines->current());
        $lines->next();
        static::assertNull($lines->current());

        $stream->close();
    }

    public function test_reading_lines_with_falsy_values_preserves_all_lines(): void
    {
        $content = "header\n0\n\nvalue\n0\nlast";
        $this->givenFileExists('flow-php', 'falsy.csv', $content);

        $stream = azure_filesystem($this->blobService('flow-php'))->readFrom(path('azure-blob://falsy.csv'));

        $lines = iterator_to_array($stream->readLines());

        static::assertSame(['header', '0', '', 'value', '0', 'last'], $lines);

        $stream->close();
    }
}
