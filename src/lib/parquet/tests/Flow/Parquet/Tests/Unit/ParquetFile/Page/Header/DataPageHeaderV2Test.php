<?php

declare(strict_types=1);

namespace Flow\Parquet\Tests\Unit\ParquetFile\Page\Header;

use Flow\Parquet\Exception\InvalidArgumentException;
use Flow\Parquet\Options;
use Flow\Parquet\ParquetFile\Encodings;
use Flow\Parquet\ParquetFile\Page\Header\DataPageHeaderV2;
use Flow\Parquet\ThriftModel\DataPageHeaderV2 as ThriftDataPageHeaderV2;
use PHPUnit\Framework\Attributes\TestWith;
use PHPUnit\Framework\TestCase;

final class DataPageHeaderV2Test extends TestCase
{
    #[TestWith([null, true])]
    #[TestWith([true, true])]
    #[TestWith([false, false])]
    public function test_is_compressed_reads_a_missing_flag_as_true(?bool $flag, bool $expected): void
    {
        static::assertSame(
            $expected,
            new DataPageHeaderV2(2, 0, 2, Encodings::PLAIN, 0, 0, $flag, null)->isCompressed(),
        );
    }

    public function test_a_header_without_an_encoding_is_corrupt(): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessageIsOrContains(
            'Parquet DataPageHeaderV2 has no required field "encoding", the page header is corrupt',
        );

        DataPageHeaderV2::fromThrift(new ThriftDataPageHeaderV2([
            'num_values' => 2,
            'num_nulls' => 0,
            'num_rows' => 2,
            'definition_levels_byte_length' => 0,
            'repetition_levels_byte_length' => 0,
        ]), new Options());
    }
}
