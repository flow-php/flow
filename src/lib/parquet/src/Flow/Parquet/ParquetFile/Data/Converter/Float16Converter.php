<?php

declare(strict_types=1);

namespace Flow\Parquet\ParquetFile\Data\Converter;

use Flow\Parquet\Exception\RuntimeException;
use Flow\Parquet\Options;
use Flow\Parquet\ParquetFile\Data\Converter;
use Flow\Parquet\ParquetFile\Schema\FlatColumn;
use Flow\Parquet\ParquetFile\Schema\LogicalType;

use function abs;
use function chr;
use function get_debug_type;
use function is_float;
use function is_infinite;
use function is_int;
use function is_nan;
use function is_string;
use function ord;
use function pack;
use function strlen;
use function unpack;

use const INF;
use const NAN;

final readonly class Float16Converter implements Converter
{
    private const int EXPONENT_BIAS = 15;

    private const int INFINITY_BITS = 0x7C00;

    private const int NAN_BITS = 0x7E00;

    public static function forColumn(FlatColumn $column, Options $options): ?self
    {
        return $column->logicalType()?->name() === LogicalType::FLOAT16 ? new self() : null;
    }

    public function fromParquetType(mixed $data): float
    {
        if (!is_string($data) || strlen($data) !== 2) {
            throw new RuntimeException('FLOAT16 must be read as 2 bytes from Parquet file');
        }

        $bits = ord($data[0]) | (ord($data[1]) << 8);
        $exponent = ($bits >> 10) & 0x1F;
        $fraction = $bits & 0x3FF;

        $magnitude = match ($exponent) {
            0 => $fraction * (2 ** (-24)),
            0x1F => $fraction === 0 ? INF : NAN,
            default => (0x400 + $fraction) * (2 ** ($exponent - 25)),
        };

        return ($bits & 0x8000) === 0 ? $magnitude : -$magnitude;
    }

    public function toParquetType(mixed $data): string
    {
        if (!is_float($data) && !is_int($data)) {
            throw new RuntimeException('FLOAT16 must be written as a float or an int, got ' . get_debug_type($data));
        }

        $bits =
            ((ord(pack('E', (float) $data)[0]) & 0x80) === 0 ? 0 : 0x8000) | $this->magnitudeBits(abs((float) $data));

        return chr($bits & 0xFF) . chr($bits >> 8);
    }

    private function magnitudeBits(float $magnitude): int
    {
        if (is_nan($magnitude)) {
            return self::NAN_BITS;
        }

        if (is_infinite($magnitude)) {
            return self::INFINITY_BITS;
        }

        if ($magnitude === 0.0) {
            return 0;
        }

        /** @var array{1: int} $unpacked */
        $unpacked = unpack('J', pack('E', $magnitude));
        $exponent = (($unpacked[1] >> 52) & 0x7FF) - 1023;
        $significand = ($unpacked[1] & 0xF_FFFF_FFFF_FFFF) | (1 << 52);

        if ($exponent > self::EXPONENT_BIAS) {
            return self::INFINITY_BITS;
        }

        // A normal half keeps 10 of the 52 fraction bits; a subnormal half counts units of 2^-24.
        $shift = $exponent >= (1 - self::EXPONENT_BIAS) ? 42 : 28 - $exponent;

        if ($shift > 53) {
            return 0;
        }

        $kept = $significand >> $shift;
        $dropped = $significand & ((1 << $shift) - 1);
        $half = 1 << ($shift - 1);
        $rounded = $kept + ($dropped > $half || ($dropped === $half && ($kept & 1) === 1) ? 1 : 0);

        $bits = $exponent >= (1 - self::EXPONENT_BIAS)
            ? (($exponent + self::EXPONENT_BIAS) << 10) + $rounded - 0x400
            : $rounded;

        return $bits >= self::INFINITY_BITS ? self::INFINITY_BITS : $bits;
    }
}
