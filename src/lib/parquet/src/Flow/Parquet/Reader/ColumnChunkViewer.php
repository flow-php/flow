<?php

declare(strict_types=1);

namespace Flow\Parquet\Reader;

use Flow\Filesystem\SourceStream;
use Flow\Parquet\Exception\RuntimeException;
use Flow\Parquet\Options;
use Flow\Parquet\ParquetFile\Page\Header\Type;
use Flow\Parquet\ParquetFile\Page\PageHeader;
use Flow\Parquet\ParquetFile\RowGroup\ColumnChunk;
use Generator;

use function fclose;
use function fseek;
use function ftell;

final readonly class ColumnChunkViewer
{
    private ChunkBuffer $buffer;

    public function __construct(
        private Options $options,
    ) {
        $this->buffer = new ChunkBuffer($options);
    }

    /**
     * The chunk's dictionary page header, if any, then its data page headers.
     *
     * @return \Generator<PageHeader>
     */
    public function view(ColumnChunk $columnChunk, SourceStream $stream): Generator
    {
        $pageStream = $this->buffer->of($columnChunk, $stream);
        $viewedValues = 0;

        while ($viewedValues < $columnChunk->valuesCount()) {
            $header = PageHeader::read($pageStream, $this->options);

            if ($header === null) {
                break;
            }

            $currentPosition = ftell($pageStream);

            if ($currentPosition === false) {
                throw new RuntimeException('Cannot determine current page stream position');
            }

            fseek($pageStream, $currentPosition + $header->compressedPageSize());

            if ($header->type() === Type::INDEX_PAGE) {
                continue;
            }

            $viewedValues += $header->dataValuesCount() ?? 0;

            yield $header;
        }

        fclose($pageStream);

        if ($viewedValues < $columnChunk->valuesCount()) {
            throw new RuntimeException(
                "Column {$columnChunk->flatPath()}: column chunk ends after {$viewedValues} of {$columnChunk->valuesCount()} values",
            );
        }
    }
}
