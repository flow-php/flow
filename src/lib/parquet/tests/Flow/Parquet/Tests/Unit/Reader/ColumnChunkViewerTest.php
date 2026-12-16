<?php

declare(strict_types=1);

namespace Flow\Parquet\Tests\Unit\Reader;

use Flow\Filesystem\Stream\MemorySourceStream;
use Flow\Parquet\Exception\RuntimeException;
use Flow\Parquet\Options;
use Flow\Parquet\ParquetFile\Page\Header\Type;
use Flow\Parquet\ParquetFile\Page\PageHeader;
use Flow\Parquet\ParquetFile\Schema\FlatColumn;
use Flow\Parquet\ParquetFile\Schema\Repetition;
use Flow\Parquet\Reader;
use Flow\Parquet\Reader\ColumnChunkViewer;
use Flow\Parquet\Tests\Context\MemoryParquetFile;
use Flow\Parquet\Tests\Context\ThriftBytes;
use Flow\Parquet\Tests\Mother\ColumnChunkMother;
use Flow\Parquet\ThriftModel\DataPageHeader as ThriftDataPageHeader;
use Flow\Parquet\ThriftModel\PageHeader as ThriftPageHeader;
use PHPUnit\Framework\TestCase;

use function array_map;
use function count;
use function iterator_to_array;
use function pack;
use function strlen;

final class ColumnChunkViewerTest extends TestCase
{
    public function test_the_viewer_lists_the_pages_of_a_parquet_816_chunk(): void
    {
        $bytes = MemoryParquetFile::pagedColumns();
        $file = MemoryParquetFile::read(Reader::php(), $bytes);
        $chunk = $file->metadata()->rowGroups()->all()[0]->getColumnChunk($file->schema()->getFlat('word'));
        $viewer = new ColumnChunkViewer(new Options());

        static::assertCount(
            count(iterator_to_array($viewer->view($chunk, new MemorySourceStream($bytes)), false)),
            iterator_to_array(
                $viewer->view(ColumnChunkMother::parquet816($chunk), new MemorySourceStream($bytes)),
                false,
            ),
        );
    }

    public function test_a_chunk_that_ends_before_its_values_count_is_refused(): void
    {
        $bytes = MemoryParquetFile::pagedColumns();
        $file = MemoryParquetFile::read(Reader::php(), $bytes);
        $chunk = $file->metadata()->rowGroups()->all()[0]->getColumnChunk($file->schema()->getFlat('word'));

        $this->expectException(RuntimeException::class);
        $this->expectExceptionMessageIsOrContains(
            "Column word: column chunk ends after {$chunk->valuesCount()} of "
            . ($chunk->valuesCount() + 5)
            . ' values',
        );

        iterator_to_array(new ColumnChunkViewer(new Options())->view(
            ColumnChunkMother::claimingValues($chunk, $chunk->valuesCount() + 5),
            new MemorySourceStream($bytes),
        ));
    }

    public function test_an_index_page_is_skipped(): void
    {
        $bytes =
            ThriftBytes::of(new ThriftPageHeader([
                'type' => 1,
                'uncompressed_page_size' => 3,
                'compressed_page_size' => 3,
            ]))
            . 'xyz'
            . ThriftBytes::of(new ThriftPageHeader([
                'type' => 0,
                'uncompressed_page_size' => 8,
                'compressed_page_size' => 8,
                'data_page_header' => new ThriftDataPageHeader([
                    'num_values' => 2,
                    'encoding' => 0,
                    'definition_level_encoding' => 3,
                    'repetition_level_encoding' => 3,
                ]),
            ]))
            . pack('VV', 1, 2);

        static::assertSame(
            [Type::DATA_PAGE],
            array_map(
                static fn(PageHeader $header): Type => $header->type(),
                iterator_to_array(
                    new ColumnChunkViewer(new Options())->view(
                        ColumnChunkMother::spanning(FlatColumn::int32('i', Repetition::REQUIRED), 0, strlen($bytes)),
                        new MemorySourceStream($bytes),
                    ),
                    false,
                ),
            ),
        );
    }
}
