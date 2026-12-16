<?php

declare(strict_types=1);

namespace Flow\Parquet\ParquetFile\Page\Header;

use Flow\Parquet\Exception\InvalidArgumentException;
use Flow\Parquet\ParquetFile\Encodings;
use Flow\Parquet\ParquetFile\Statistics;
use Flow\Parquet\ThriftModel\DataPageHeader as ThriftDataPageHeader;

final readonly class DataPageHeader
{
    public function __construct(
        private Encodings $encoding,
        private Encodings $repetitionLevelEncoding,
        private Encodings $definitionLevelEncoding,
        private int $valuesCount,
        private ?Statistics $statistics = null,
    ) {}

    public static function fromThrift(ThriftDataPageHeader $thrift): self
    {
        return new self(
            Encodings::fromThrift(
                $thrift->encoding ?? throw InvalidArgumentException::missingThriftField(
                    'DataPageHeader',
                    'encoding',
                    'page header',
                ),
            ),
            Encodings::fromThrift(
                $thrift->repetition_level_encoding ?? throw InvalidArgumentException::missingThriftField(
                    'DataPageHeader',
                    'repetition_level_encoding',
                    'page header',
                ),
            ),
            Encodings::fromThrift(
                $thrift->definition_level_encoding ?? throw InvalidArgumentException::missingThriftField(
                    'DataPageHeader',
                    'definition_level_encoding',
                    'page header',
                ),
            ),
            (int) $thrift->num_values,
            $thrift->statistics !== null ? Statistics::fromThrift($thrift->statistics) : null,
        );
    }

    public function definitionLevelEncoding(): Encodings
    {
        return $this->definitionLevelEncoding;
    }

    public function encoding(): Encodings
    {
        return $this->encoding;
    }

    public function repetitionLevelEncoding(): Encodings
    {
        return $this->repetitionLevelEncoding;
    }

    public function statistics(): ?Statistics
    {
        return $this->statistics;
    }

    public function toThrift(): ThriftDataPageHeader
    {
        return new ThriftDataPageHeader([
            'num_values' => $this->valuesCount,
            'encoding' => $this->encoding->value,
            'definition_level_encoding' => $this->definitionLevelEncoding->value,
            'repetition_level_encoding' => $this->repetitionLevelEncoding->value,
            'statistics' => $this->statistics?->toThrift(),
        ]);
    }

    public function valuesCount(): int
    {
        return $this->valuesCount;
    }
}
