<?php

declare(strict_types=1);

namespace Flow\Parquet\Tests\Unit\ParquetFile\Page\Header;

use Flow\Parquet\Exception\InvalidArgumentException;
use Flow\Parquet\ParquetFile\Page\Header\DictionaryPageHeader;
use Flow\Parquet\ThriftModel\DictionaryPageHeader as ThriftDictionaryPageHeader;
use PHPUnit\Framework\TestCase;

final class DictionaryPageHeaderTest extends TestCase
{
    public function test_a_header_without_an_encoding_is_corrupt(): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessageIsOrContains(
            'Parquet DictionaryPageHeader has no required field "encoding", the page header is corrupt',
        );

        DictionaryPageHeader::fromThrift(new ThriftDictionaryPageHeader(['num_values' => 2]));
    }
}
