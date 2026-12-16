<?php

declare(strict_types=1);

namespace Flow\Parquet\Tests\Unit\BinaryReader;

use Flow\Parquet\BinaryReader\BinaryBufferReader;
use Flow\Parquet\Exception\OutOfBoundsException;
use PHPUnit\Framework\TestCase;

use function pack;

final class BinaryBufferReaderTest extends TestCase
{
    public function test_read_var_int(): void
    {
        // Using examples:
        // 1 is encoded as 00000001
        // 300 is encoded as 10101100 00000010
        $buffer = pack('C*', 0x01, 0xAC, 0x02);
        $reader = new BinaryBufferReader($buffer);

        // First varint should be 1
        $result1 = $reader->readVarInt();
        static::assertSame(1, $result1);

        // Second varint should be 300
        $result2 = $reader->readVarInt();
        static::assertSame(300, $result2);
    }

    public function test_reading_past_the_end_of_the_buffer_is_refused(): void
    {
        $this->expectException(OutOfBoundsException::class);
        $this->expectExceptionMessageIsOrContains('Cannot read 3 bytes, the buffer has 2 left');

        new BinaryBufferReader('ab')->readBytes(3);
    }
}
