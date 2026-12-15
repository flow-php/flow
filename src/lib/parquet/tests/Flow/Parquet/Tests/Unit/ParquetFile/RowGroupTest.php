<?php

declare(strict_types=1);

namespace Flow\Parquet\Tests\Unit\ParquetFile;

use Flow\Parquet\Exception\InvalidArgumentException;
use Flow\Parquet\ParquetFile\RowGroup;
use Flow\Parquet\ThriftModel\RowGroup as ThriftRowGroup;
use PHPUnit\Framework\TestCase;

final class RowGroupTest extends TestCase
{
    public function test_a_row_group_without_columns_is_corrupt(): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessageIsOrContains(
            'Parquet RowGroup has no required field "columns", the file footer is corrupt',
        );

        RowGroup::fromThrift(new ThriftRowGroup(['total_byte_size' => 0, 'num_rows' => 0]));
    }
}
