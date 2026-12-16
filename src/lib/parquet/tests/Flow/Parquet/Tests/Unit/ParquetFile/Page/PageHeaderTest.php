<?php

declare(strict_types=1);

namespace Flow\Parquet\Tests\Unit\ParquetFile\Page;

use Flow\Parquet\Exception\InvalidArgumentException;
use Flow\Parquet\Exception\RuntimeException;
use Flow\Parquet\Options;
use Flow\Parquet\ParquetFile\Page\PageHeader;
use Flow\Parquet\Tests\Context\ThriftBytes;
use Flow\Parquet\ThriftModel\DataPageHeader;
use Flow\Parquet\ThriftModel\PageHeader as ThriftPageHeader;
use PHPUnit\Framework\TestCase;

use function fopen;
use function ftell;
use function fwrite;
use function rewind;
use function strlen;

final class PageHeaderTest extends TestCase
{
    public function test_a_header_is_read_and_the_stream_left_after_it(): void
    {
        $bytes = ThriftBytes::of(new ThriftPageHeader([
            'type' => 0,
            'uncompressed_page_size' => 10,
            'compressed_page_size' => 8,
            'data_page_header' => new DataPageHeader([
                'num_values' => 2,
                'encoding' => 0,
                'definition_level_encoding' => 3,
                'repetition_level_encoding' => 3,
            ]),
        ]));
        $stream = fopen('php://memory', 'rb+') ?: static::fail('No memory stream');
        fwrite($stream, $bytes . 'page');
        rewind($stream);

        static::assertSame(8, PageHeader::read($stream, new Options())?->compressedPageSize());
        static::assertSame(strlen($bytes), ftell($stream));
    }

    public function test_bytes_that_are_no_header_are_refused_with_their_offset(): void
    {
        $stream = fopen('php://memory', 'rb+') ?: static::fail('No memory stream');
        fwrite($stream, "\xFF\xFF\xFF\xFF");
        rewind($stream);

        $this->expectException(RuntimeException::class);
        $this->expectExceptionMessageIsOrContains('Cannot read page header at offset 0');

        PageHeader::read($stream, new Options());
    }

    public function test_no_header_at_the_end_of_the_stream_is_null_and_keeps_the_position(): void
    {
        $stream = fopen('php://memory', 'rb+') ?: static::fail('No memory stream');
        fwrite($stream, "\xFF");

        static::assertNull(PageHeader::read($stream, new Options()));
        static::assertSame(1, ftell($stream));
    }

    public function test_a_header_without_a_type_is_corrupt(): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessageIsOrContains(
            'Parquet PageHeader has no required field "type", the page header is corrupt',
        );

        PageHeader::fromThrift(new ThriftPageHeader([
            'compressed_page_size' => 1,
            'uncompressed_page_size' => 1,
        ]), new Options());
    }
}
