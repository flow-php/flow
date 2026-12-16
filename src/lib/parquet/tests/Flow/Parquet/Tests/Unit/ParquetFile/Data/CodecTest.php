<?php

declare(strict_types=1);

namespace Flow\Parquet\Tests\Unit\ParquetFile\Data;

use Flow\Parquet\Exception\RuntimeException;
use Flow\Parquet\Option;
use Flow\Parquet\Options;
use Flow\Parquet\ParquetFile\Compressions;
use Flow\Parquet\ParquetFile\Data\Codec;
use PHPUnit\Framework\Attributes\Group;
use PHPUnit\Framework\Attributes\TestWith;
use PHPUnit\Framework\TestCase;
use RuntimeException as MissingExtensionException;

use function extension_loaded;
use function lz4_compress;
use function lz4_compress_frame;
use function lz4_uncompress;
use function pack;
use function strlen;
use function substr;

final class CodecTest extends TestCase
{
    #[Group('brotli-extension')]
    public function test_brotli(): void
    {
        if (!extension_loaded('brotli')) {
            static::markTestSkipped('The Brotli extension is not available');
        }

        $data = 'this is some test data to be compressed';

        $codec = new Codec(new Options());

        static::assertSame($data, $codec->decompress(
            $codec->compress($data, Compressions::BROTLI),
            Compressions::BROTLI,
        ));
    }

    #[TestWith([Compressions::UNCOMPRESSED])]
    #[TestWith([Compressions::SNAPPY])]
    #[TestWith([Compressions::GZIP])]
    #[TestWith([Compressions::LZ4])]
    #[TestWith([Compressions::LZ4_RAW])]
    #[TestWith([Compressions::BROTLI])]
    #[TestWith([Compressions::ZSTD])]
    public function test_decompressing_zero_uncompressed_size_returns_empty_string(Compressions $compression): void
    {
        static::assertSame('', new Codec(new Options())->decompress('', $compression, 0));
    }

    #[TestWith([Compressions::UNCOMPRESSED])]
    #[TestWith([Compressions::SNAPPY])]
    #[TestWith([Compressions::GZIP])]
    public function test_decompressed_size_other_than_the_declared_size_throws(Compressions $compression): void
    {
        $codec = new Codec(new Options());

        $this->expectException(RuntimeException::class);
        $this->expectExceptionMessageIsOrContains(
            "Decompressed {$compression->name} page is 4 bytes, the page header declares 5",
        );

        $codec->decompress($codec->compress('data', $compression), $compression, 5);
    }

    #[Group('brotli-extension')]
    public function test_brotli_decompressed_size_other_than_the_declared_size_throws(): void
    {
        if (!extension_loaded('brotli')) {
            static::markTestSkipped('The Brotli extension is not available');
        }

        $codec = new Codec(new Options());

        $this->expectException(RuntimeException::class);
        $this->expectExceptionMessageIsOrContains('Decompressed BROTLI page is 4 bytes, the page header declares 5');

        $codec->decompress($codec->compress('data', Compressions::BROTLI), Compressions::BROTLI, 5);
    }

    #[Group('lz4-extension')]
    #[TestWith([Compressions::LZ4])]
    #[TestWith([Compressions::LZ4_RAW])]
    public function test_lz4_decompressed_size_other_than_the_declared_size_throws(Compressions $compression): void
    {
        if (!extension_loaded('lz4')) {
            static::markTestSkipped('The lz4 extension is not available');
        }

        $codec = new Codec(new Options());

        $this->expectException(RuntimeException::class);
        $this->expectExceptionMessageIsOrContains(
            "Decompressed {$compression->name} page is 4 bytes, the page header declares 5",
        );

        $codec->decompress($codec->compress('data', $compression), $compression, 5);
    }

    #[Group('zstd-extension')]
    public function test_zstd_decompressed_size_other_than_the_declared_size_throws(): void
    {
        if (!extension_loaded('zstd')) {
            static::markTestSkipped('The Zstd extension is not available');
        }

        $codec = new Codec(new Options());

        $this->expectException(RuntimeException::class);
        $this->expectExceptionMessageIsOrContains('Decompressed ZSTD page is 4 bytes, the page header declares 5');

        $codec->decompress($codec->compress('data', Compressions::ZSTD), Compressions::ZSTD, 5);
    }

    public function test_gzip_with_two_members_decompresses_both(): void
    {
        $codec = new Codec(new Options());

        static::assertSame('firstsecond', $codec->decompress(
            $codec->compress('first', Compressions::GZIP) . $codec->compress('second', Compressions::GZIP),
            Compressions::GZIP,
            11,
        ));
    }

    public function test_gzip_member_followed_by_garbage_is_refused(): void
    {
        $codec = new Codec(new Options());

        $this->expectException(RuntimeException::class);
        $this->expectExceptionMessageIsOrContains('Failed to decompress data');

        $codec->decompress($codec->compress('first', Compressions::GZIP) . 'not gzip', Compressions::GZIP, 5);
    }

    public function test_gzip(): void
    {
        $data = 'this is some test data to be compressed';

        $codec = new Codec(new Options()->set(Option::GZIP_COMPRESSION_LEVEL, 9));

        static::assertSame($data, $codec->decompress($codec->compress($data, Compressions::GZIP), Compressions::GZIP));
    }

    #[Group('lz4-extension')]
    public function test_lz4(): void
    {
        if (!extension_loaded('lz4')) {
            static::markTestSkipped('The lz4 extension is not available');
        }

        $data = 'this is some test data to be compressed';

        $codec = new Codec(new Options());

        static::assertSame($data, $codec->decompress(
            $codec->compress($data, Compressions::LZ4),
            Compressions::LZ4,
            strlen($data),
        ));
    }

    #[Group('lz4-extension')]
    #[TestWith([Compressions::LZ4])]
    #[TestWith([Compressions::LZ4_RAW])]
    public function test_lz4_empty_round_trip(Compressions $compression): void
    {
        if (!extension_loaded('lz4')) {
            static::markTestSkipped('The lz4 extension is not available');
        }

        $codec = new Codec(new Options());

        static::assertSame('', $codec->decompress($codec->compress('', $compression), $compression, 0));
    }

    #[Group('lz4-extension')]
    public function test_lz4_raw(): void
    {
        if (!extension_loaded('lz4')) {
            static::markTestSkipped('The lz4 extension is not available');
        }

        $data = 'this is some test data to be compressed';

        $codec = new Codec(new Options());

        static::assertSame($data, $codec->decompress(
            $codec->compress($data, Compressions::LZ4_RAW),
            Compressions::LZ4_RAW,
            strlen($data),
        ));
    }

    #[Group('snappy-extension')]
    public function test_snappy(): void
    {
        if (!extension_loaded('snappy')) {
            static::markTestSkipped('The snappy extension is not available');
        }

        $data = 'this is some test data to be compressed';

        $codec = new Codec(new Options());

        static::assertSame($data, $codec->decompress(
            $codec->compress($data, Compressions::SNAPPY),
            Compressions::SNAPPY,
        ));
    }

    public function test_lz4_without_the_extension_is_refused(): void
    {
        if (extension_loaded('lz4')) {
            static::markTestSkipped('The lz4 extension is available');
        }

        $this->expectException(MissingExtensionException::class);
        $this->expectExceptionMessageIsOrContains('The lz4 extension is not available');

        new Codec(new Options())->decompress('lz4 raw block', Compressions::LZ4_RAW, 13);
    }

    public function test_snappy_polyfill(): void
    {
        if (extension_loaded('snappy')) {
            static::markTestSkipped('The snappy extension is available');
        }

        $data = 'this is some test data to be compressed';

        $codec = new Codec(new Options());

        static::assertSame($data, $codec->decompress(
            $codec->compress($data, Compressions::SNAPPY),
            Compressions::SNAPPY,
        ));
    }

    public function test_snappy_uncompressed(): void
    {
        $data = 'this is some test data to be compressed';

        $codec = new Codec(new Options());

        static::assertSame($data, $codec->decompress(
            $codec->compress($data, Compressions::UNCOMPRESSED),
            Compressions::UNCOMPRESSED,
        ));
    }

    #[Group('zstd-extension')]
    public function test_zstd(): void
    {
        if (!extension_loaded('zstd')) {
            static::markTestSkipped('The Zstd extension is not available');
        }

        $data = 'this is some test data to be compressed';

        $codec = new Codec(new Options());

        static::assertSame($data, $codec->decompress($codec->compress($data, Compressions::ZSTD), Compressions::ZSTD));
    }

    #[Group('lz4-extension')]
    public function test_lz4_hadoop_single_block(): void
    {
        if (!extension_loaded('lz4')) {
            static::markTestSkipped('The lz4 extension is not available');
        }

        $block = substr((string) lz4_compress('hadoop framed block'), 4);

        static::assertSame('hadoop framed block', new Codec(new Options())->decompress(
            pack('NN', 19, strlen($block)) . $block,
            Compressions::LZ4,
            19,
        ));
    }

    #[Group('lz4-extension')]
    public function test_lz4_hadoop_multi_block(): void
    {
        if (!extension_loaded('lz4')) {
            static::markTestSkipped('The lz4 extension is not available');
        }

        $first = substr((string) lz4_compress('first block '), 4);
        $second = substr((string) lz4_compress('second block'), 4);

        static::assertSame('first block second block', new Codec(new Options())->decompress(
            pack('NN', 12, strlen($first)) . $first . pack('NN', 12, strlen($second)) . $second,
            Compressions::LZ4,
            24,
        ));
    }

    #[Group('lz4-extension')]
    public function test_lz4_frame(): void
    {
        if (!extension_loaded('lz4')) {
            static::markTestSkipped('The lz4 extension is not available');
        }

        static::assertSame('an lz4 frame', new Codec(new Options())->decompress(
            (string) lz4_compress_frame('an lz4 frame'),
            Compressions::LZ4,
            12,
        ));
    }

    #[Group('lz4-extension')]
    public function test_lz4_raw_block(): void
    {
        if (!extension_loaded('lz4')) {
            static::markTestSkipped('The lz4 extension is not available');
        }

        static::assertSame('a raw lz4 block', new Codec(new Options())->decompress(
            substr((string) lz4_compress('a raw lz4 block'), 4),
            Compressions::LZ4,
            15,
        ));
    }

    #[Group('lz4-extension')]
    public function test_lz4_is_written_with_hadoop_framing(): void
    {
        if (!extension_loaded('lz4')) {
            static::markTestSkipped('The lz4 extension is not available');
        }

        $page = new Codec(new Options())->compress('hadoop framed block', Compressions::LZ4);

        static::assertSame(pack('NN', 19, strlen($page) - 8), substr($page, 0, 8));
        static::assertSame('hadoop framed block', lz4_uncompress(pack('V', 19) . substr($page, 8)));
    }

    #[Group('lz4-extension')]
    public function test_lz4_page_flow_wrote_with_the_php_lz4_size_prefix_still_reads(): void
    {
        if (!extension_loaded('lz4')) {
            static::markTestSkipped('The lz4 extension is not available');
        }

        static::assertSame('this is some test data to be compressed', new Codec(new Options())->decompress(
            (string) lz4_compress('this is some test data to be compressed'),
            Compressions::LZ4,
            39,
        ));
    }

    #[Group('lz4-extension')]
    public function test_lz4_hadoop_header_with_a_corrupt_block_is_refused(): void
    {
        if (!extension_loaded('lz4')) {
            static::markTestSkipped('The lz4 extension is not available');
        }

        $this->expectException(RuntimeException::class);
        $this->expectExceptionMessageIsOrContains(
            'LZ4 page is neither Hadoop-framed, an LZ4 frame, a raw LZ4 block nor a php-lz4 size-prefixed block',
        );

        new Codec(new Options())->decompress(pack('NN', 4, 3) . "\xFF\xFF\xFF", Compressions::LZ4, 4);
    }

    #[Group('lz4-extension')]
    public function test_lz4_of_no_known_framing_is_refused(): void
    {
        if (!extension_loaded('lz4')) {
            static::markTestSkipped('The lz4 extension is not available');
        }

        $this->expectException(RuntimeException::class);
        $this->expectExceptionMessageIsOrContains(
            'LZ4 page is neither Hadoop-framed, an LZ4 frame, a raw LZ4 block nor a php-lz4 size-prefixed block',
        );

        new Codec(new Options())->decompress(
            substr((string) lz4_compress('a raw lz4 block'), 4),
            Compressions::LZ4,
            99,
        );
    }
}
