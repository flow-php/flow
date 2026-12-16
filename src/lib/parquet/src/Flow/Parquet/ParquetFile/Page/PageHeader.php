<?php

declare(strict_types=1);

namespace Flow\Parquet\ParquetFile\Page;

use Flow\Parquet\Exception\InvalidArgumentException;
use Flow\Parquet\Exception\RuntimeException;
use Flow\Parquet\Options;
use Flow\Parquet\ParquetFile\Encodings;
use Flow\Parquet\ParquetFile\Page\Header\DataPageHeader;
use Flow\Parquet\ParquetFile\Page\Header\DataPageHeaderV2;
use Flow\Parquet\ParquetFile\Page\Header\DictionaryPageHeader;
use Flow\Parquet\ParquetFile\Page\Header\Type;
use Flow\Parquet\Thrift\CompactProtocol;
use Flow\Parquet\Thrift\PhpFileStream;
use Flow\Parquet\ThriftModel\PageHeader as ThriftPageHeader;
use Throwable;

use function array_key_exists;
use function feof;
use function fstat;
use function ftell;

final readonly class PageHeader
{
    public function __construct(
        private Type $type,
        private int $compressedPageSize,
        private int $uncompressedPageSize,
        private ?DataPageHeader $dataPageHeader,
        private ?DataPageHeaderV2 $dataPageHeaderV2,
        private ?DictionaryPageHeader $dictionaryPageHeader,
    ) {}

    /**
     * The header at the stream's position, which is left after it; null at the end of the stream.
     *
     * @param resource $stream
     */
    public static function read($stream, Options $options): ?self
    {
        $currentOffset = ftell($stream);

        if ($currentOffset === false) {
            throw new RuntimeException('Cannot determine the page stream position of a page header');
        }

        $stat = fstat($stream);

        if (feof($stream) || ($stat !== false && array_key_exists('size', $stat) && $currentOffset === $stat['size'])) {
            return null;
        }

        try {
            $thriftHeader = new ThriftPageHeader();
            @$thriftHeader->read(new CompactProtocol(new PhpFileStream($stream)));

            return self::fromThrift($thriftHeader, $options);
        } catch (Throwable $previous) {
            throw new RuntimeException(
                "Cannot read page header at offset {$currentOffset}: {$previous->getMessage()}",
                previous: $previous,
            );
        }
    }

    public static function fromThrift(ThriftPageHeader $thrift, Options $options): self
    {
        return new self(
            Type::from(
                $thrift->type ?? throw InvalidArgumentException::missingThriftField(
                    'PageHeader',
                    'type',
                    'page header',
                ),
            ),
            (int) $thrift->compressed_page_size,
            (int) $thrift->uncompressed_page_size,
            $thrift->data_page_header !== null ? DataPageHeader::fromThrift($thrift->data_page_header) : null,
            $thrift->data_page_header_v2 !== null
                ? DataPageHeaderV2::fromThrift($thrift->data_page_header_v2, $options)
                : null,
            $thrift->dictionary_page_header !== null
                ? DictionaryPageHeader::fromThrift($thrift->dictionary_page_header)
                : null,
        );
    }

    public function compressedPageSize(): int
    {
        return $this->compressedPageSize;
    }

    public function dataPageHeader(): ?DataPageHeader
    {
        return $this->dataPageHeader;
    }

    public function dataPageHeaderV2(): ?DataPageHeaderV2
    {
        return $this->dataPageHeaderV2;
    }

    public function dataValuesCount(): ?int
    {
        if ($this->dataPageHeader !== null) {
            return $this->dataPageHeader->valuesCount();
        }

        if ($this->dataPageHeaderV2 !== null) {
            return $this->dataPageHeaderV2->valuesCount();
        }

        return null;
    }

    public function dictionaryPageHeader(): ?DictionaryPageHeader
    {
        return $this->dictionaryPageHeader;
    }

    public function dictionaryValuesCount(): ?int
    {
        if ($this->dictionaryPageHeader !== null) {
            return $this->dictionaryPageHeader->valuesCount();
        }

        return null;
    }

    public function encoding(): Encodings
    {
        if ($this->dictionaryPageHeader !== null) {
            return $this->dictionaryPageHeader->encoding();
        }

        if ($this->dataPageHeaderV2 !== null) {
            return $this->dataPageHeaderV2->encoding();
        }

        if ($this->dataPageHeader === null) {
            throw new RuntimeException('PageHeader has no encoding: missing all page sub-headers');
        }

        return $this->dataPageHeader->encoding();
    }

    public function toThrift(): ThriftPageHeader
    {
        return new ThriftPageHeader([
            'type' => $this->type->value,
            'compressed_page_size' => $this->compressedPageSize,
            'uncompressed_page_size' => $this->uncompressedPageSize,
            'crc' => null,
            'data_page_header' => $this->dataPageHeader?->toThrift(),
            'data_page_header_v2' => $this->dataPageHeaderV2?->toThrift(),
            'dictionary_page_header' => $this->dictionaryPageHeader?->toThrift(),
            'index_page_header' => null,
        ]);
    }

    public function type(): Type
    {
        return $this->type;
    }

    public function uncompressedPageSize(): int
    {
        return $this->uncompressedPageSize;
    }
}
