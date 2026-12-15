<?php

declare(strict_types=1);

namespace Flow\Parquet\Tests\Unit\Thrift;

use PHPUnit\Framework\TestCase;
use RuntimeException;
use Thrift\Exception\TProtocolException;

final class TProtocolExceptionTest extends TestCase
{
    public function test_it_is_a_native_runtime_exception_with_its_code(): void
    {
        $exception = new TProtocolException('Varint is longer than 10 bytes', TProtocolException::INVALID_DATA);

        static::assertInstanceOf(RuntimeException::class, $exception);
        static::assertSame('Varint is longer than 10 bytes', $exception->getMessage());
        static::assertSame(1, $exception->getCode());
        static::assertSame(6, TProtocolException::DEPTH_LIMIT);
    }
}
