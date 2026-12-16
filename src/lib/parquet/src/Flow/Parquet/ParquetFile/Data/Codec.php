<?php

declare(strict_types=1);

namespace Flow\Parquet\ParquetFile\Data;

use Flow\Parquet\Exception\RuntimeException;
use Flow\Parquet\Option;
use Flow\Parquet\Options;
use Flow\Parquet\ParquetFile\Compressions;

use function brotli_compress;
use function brotli_uncompress;
use function gzencode;
use function inflate_add;
use function inflate_get_read_len;
use function inflate_init;
use function lz4_compress;
use function lz4_uncompress;
use function lz4_uncompress_frame;
use function pack;
use function snappy_compress;
use function snappy_uncompress;
use function strlen;
use function substr;
use function unpack;
use function zstd_compress;
use function zstd_uncompress;

final readonly class Codec
{
    public function __construct(
        private Options $options,
    ) {}

    public function compress(string $data, Compressions $compression): string
    {
        $result = match ($compression) {
            Compressions::UNCOMPRESSED => $data,
            Compressions::SNAPPY => snappy_compress($data),
            Compressions::BROTLI => brotli_compress($data, $this->options->getInt(Option::BROTLI_COMPRESSION_LEVEL)),
            Compressions::GZIP => gzencode($data, $this->options->getInt(Option::GZIP_COMPRESSION_LEVEL)),
            Compressions::LZ4 => $this->compressLz4Hadoop($data),
            Compressions::LZ4_RAW => $this->compressLz4Raw($data),
            Compressions::ZSTD => zstd_compress($data, $this->options->getInt(Option::ZSTD_COMPRESSION_LEVEL)),
            default => throw new RuntimeException('Compression ' . $compression->name . ' is not supported yet'),
        };

        if ($result === false) {
            throw new RuntimeException('Failed to compress data');
        }

        return $result;
    }

    public function decompress(string $data, Compressions $compression, ?int $uncompressedSize = null): string
    {
        if ($uncompressedSize === 0) {
            return '';
        }

        $result = match ($compression) {
            Compressions::UNCOMPRESSED => $data,
            Compressions::SNAPPY => snappy_uncompress($data),
            Compressions::BROTLI => brotli_uncompress($data),
            Compressions::GZIP => $this->gunzipMembers($data),
            Compressions::LZ4 => $this->decompressLz4(
                $data,
                $uncompressedSize ?? throw new RuntimeException(
                    'An LZ4 page cannot be read without its uncompressed size',
                ),
            ),
            Compressions::LZ4_RAW => @lz4_uncompress(pack('V', $uncompressedSize ?? strlen($data)) . $data),
            Compressions::ZSTD => zstd_uncompress($data),
            default => throw new RuntimeException('Compression ' . $compression->name . ' is not supported yet'),
        };

        if ($result === false) {
            throw new RuntimeException('Failed to decompress data');
        }

        if ($uncompressedSize !== null && strlen($result) !== $uncompressedSize) {
            throw new RuntimeException(
                "Decompressed {$compression->name} page is "
                . strlen($result)
                . " bytes, the page header declares {$uncompressedSize}",
            );
        }

        return $result;
    }

    private function compressLz4Hadoop(string $data): string|false
    {
        $compressed = lz4_compress($data, $this->options->getInt(Option::LZ4_COMPRESSION_LEVEL));

        return $compressed === false
            ? false
            : pack('NN', strlen($data), strlen($compressed) - 4) . substr($compressed, 4);
    }

    private function compressLz4Raw(string $data): string|false
    {
        $compressed = lz4_compress($data, $this->options->getInt(Option::LZ4_COMPRESSION_LEVEL));

        return $compressed === false ? false : substr($compressed, 4);
    }

    private function decompressLz4(string $data, int $uncompressedSize): string
    {
        // arrow-rs falls back from Hadoop framing only when the framing itself is invalid, never on a size mismatch.
        $hadoop = $this->decompressLz4Hadoop($data, $uncompressedSize);

        if ($hadoop !== false) {
            return $hadoop;
        }

        foreach ([
            static fn(): string|false => @lz4_uncompress_frame($data),
            static fn(): string|false => @lz4_uncompress(pack('V', $uncompressedSize) . $data),
            // Flow wrote php-lz4's 4-byte LE size prefix before it wrote Hadoop framing; the prefix bounds the allocation.
            static fn(): string|false => strlen($data) > 4 && substr($data, 0, 4) === pack('V', $uncompressedSize)
                ? @lz4_uncompress($data)
                : false,
        ] as $decode) {
            $result = $decode();

            if ($result !== false && strlen($result) === $uncompressedSize) {
                return $result;
            }
        }

        throw new RuntimeException(
            'LZ4 page is neither Hadoop-framed, an LZ4 frame, a raw LZ4 block nor a php-lz4 size-prefixed block',
        );
    }

    private function decompressLz4Hadoop(string $data, int $uncompressedSize): string|false
    {
        $result = '';
        $offset = 0;

        while ((strlen($data) - $offset) >= 8) {
            /** @var array{1: int, 2: int} $sizes */
            $sizes = unpack('N2', $data, $offset);
            $offset += 8;

            if ((strlen($data) - $offset) < $sizes[2] || ($uncompressedSize - strlen($result)) < $sizes[1]) {
                return false;
            }

            $block = @lz4_uncompress(pack('V', $sizes[1]) . substr($data, $offset, $sizes[2]));

            if ($block === false || strlen($block) !== $sizes[1]) {
                return false;
            }

            $result .= $block;
            $offset += $sizes[2];
        }

        return $offset === strlen($data) ? $result : false;
    }

    private function gunzipMembers(string $data): string|false
    {
        $result = '';
        $offset = 0;

        while ($offset < strlen($data)) {
            $member = inflate_init(ZLIB_ENCODING_GZIP);

            if ($member === false) {
                return false;
            }

            $inflated = @inflate_add($member, substr($data, $offset), ZLIB_FINISH);
            $read = inflate_get_read_len($member);

            if ($inflated === false || $read === 0) {
                return false;
            }

            $result .= $inflated;
            $offset += $read;
        }

        return $result;
    }
}
