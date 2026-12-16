<?php

declare(strict_types=1);

namespace Flow\Parquet\Tests\Unit\ParquetFile;

use Flow\Parquet\Exception\RuntimeException;
use Flow\Parquet\ParquetFile\Encodings;
use PHPUnit\Framework\TestCase;

final class EncodingsTest extends TestCase
{
    public function test_a_known_thrift_encoding_is_its_case(): void
    {
        static::assertSame(Encodings::ALP, Encodings::fromThrift(10));
    }

    public function test_an_unknown_thrift_encoding_is_refused(): void
    {
        $this->expectException(RuntimeException::class);
        $this->expectExceptionMessageIsOrContains('Unknown Parquet encoding 99');

        Encodings::fromThrift(99);
    }
}
