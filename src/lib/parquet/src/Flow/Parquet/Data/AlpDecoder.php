<?php

declare(strict_types=1);

namespace Flow\Parquet\Data;

use Flow\Parquet\BinaryReader\BinaryBufferReader;
use Flow\Parquet\Exception\RuntimeException;
use Flow\Parquet\ParquetFile\Schema\PhysicalType;

use function Flow\Parquet\Binary\unpack_bits;
use function intdiv;
use function min;
use function ord;
use function pack;
use function sprintf;
use function strlen;
use function substr;
use function unpack;

final readonly class AlpDecoder
{
    private const int HEADER_SIZE = 7;

    private const int MAX_LOG_VECTOR_SIZE = 15;

    private const int MIN_LOG_VECTOR_SIZE = 3;

    private const array NEG_POW10 = [
        1.0,
        0.1,
        0.01,
        0.001,
        0.0001,
        0.00001,
        0.000001,
        0.0000001,
        0.00000001,
        0.000000001,
        0.0000000001,
        0.00000000001,
        0.000000000001,
        0.0000000000001,
        0.00000000000001,
        0.000000000000001,
        0.0000000000000001,
        0.00000000000000001,
        0.000000000000000001,
    ];

    private const array POW10 = [
        1.0,
        10.0,
        100.0,
        1000.0,
        10000.0,
        100000.0,
        1000000.0,
        10000000.0,
        100000000.0,
        1000000000.0,
        10000000000.0,
        100000000000.0,
        1000000000000.0,
        10000000000000.0,
        100000000000000.0,
        1000000000000000.0,
        10000000000000000.0,
        100000000000000000.0,
        1000000000000000000.0,
    ];

    /**
     * @return list<float>
     */
    public function decode(BinaryBufferReader $reader, PhysicalType $type, int $valuesCount): array
    {
        $width = match ($type) {
            PhysicalType::FLOAT => 4,
            PhysicalType::DOUBLE => 8,
            default => throw new RuntimeException("Invalid ALP page: ALP does not support {$type->name}"),
        };
        $page = $reader->readBytes($reader->remainingLength()->bytes());

        if (strlen($page) < self::HEADER_SIZE) {
            throw new RuntimeException(
                'Invalid ALP page: expected at least ' . self::HEADER_SIZE . ' bytes for header, got ' . strlen($page),
            );
        }

        $logVectorSize = ord($page[2]);
        /** @var array{1: int} $numElements */
        $numElements = unpack('l', substr($page, 3, 4));
        $numElements = $numElements[1];

        if ($logVectorSize >= 64) {
            throw new RuntimeException(
                "Invalid ALP page: log_vector_size {$logVectorSize} too large to represent a vector size",
            );
        }

        if ($numElements < 0) {
            throw new RuntimeException("Invalid ALP page: num_elements {$numElements} must be >= 0");
        }

        if (ord($page[0]) !== 0) {
            throw new RuntimeException('Invalid ALP page: unsupported compression mode ' . ord($page[0]));
        }

        if (ord($page[1]) !== 0) {
            throw new RuntimeException('Invalid ALP page: unsupported integer encoding ' . ord($page[1]));
        }

        if ($logVectorSize < self::MIN_LOG_VECTOR_SIZE) {
            throw new RuntimeException(
                "Invalid ALP page: log_vector_size {$logVectorSize} below min " . self::MIN_LOG_VECTOR_SIZE,
            );
        }

        if ($logVectorSize > self::MAX_LOG_VECTOR_SIZE) {
            throw new RuntimeException(
                "Invalid ALP page: log_vector_size {$logVectorSize} exceeds max " . self::MAX_LOG_VECTOR_SIZE,
            );
        }

        if ($numElements > $valuesCount) {
            throw new RuntimeException(
                "Invalid ALP page: header num_elements {$numElements} exceeds page num_values {$valuesCount}",
            );
        }

        $vectorSize = 1 << $logVectorSize;
        $numVectors = intdiv($numElements + $vectorSize - 1, $vectorSize);
        $body = substr($page, self::HEADER_SIZE);
        $bodyLength = strlen($body);

        if ($bodyLength < ($numVectors * 4)) {
            throw new RuntimeException(sprintf(
                'Invalid ALP page: expected at least %d bytes for %d offsets, got %d',
                $numVectors * 4,
                $numVectors,
                $bodyLength,
            ));
        }

        $expectedOffset = $numVectors * 4;
        $values = [];

        for ($vector = 0; $vector < $numVectors; $vector++) {
            $start = $this->offset($body, $vector);

            if ($start !== $expectedOffset) {
                throw new RuntimeException(
                    "Invalid ALP page: vector offset {$start} at index {$vector} does not match expected {$expectedOffset}",
                );
            }

            $end = ($vector + 1) < $numVectors ? $this->offset($body, $vector + 1) : $bodyLength;

            if ($end < $start || $end > $bodyLength) {
                throw new RuntimeException("Invalid ALP page: vector offset {$end} out of bounds at index {$vector}");
            }

            $vectorBytes = substr($body, $start, $end - $start);
            $vectorElements = min($vectorSize, $numElements - ($vector * $vectorSize));
            $decoded = $this->decodeVector($vectorBytes, $width, $vectorElements);
            $expectedOffset = $start + $decoded['storedSize'];

            foreach ($decoded['values'] as $value) {
                $values[] = $value;
            }
        }

        return $values;
    }

    private function decodeValue(int $encoded, int $width, int $exponent, int $factor): float
    {
        if ($width === 8) {
            return (float) $encoded * self::POW10[$factor] * self::NEG_POW10[$exponent];
        }

        // arrow-rs multiplies in f32; a double product of two f32 values rounded to f32 equals the f32 product.
        return $this->float32(
            $this->float32($this->float32((float) $encoded) * $this->float32(self::POW10[$factor]))
            * $this->float32(self::NEG_POW10[$exponent]),
        );
    }

    private function float32(float $value): float
    {
        /** @var array{1: float} $rounded */
        $rounded = unpack('g', pack('g', $value));

        return $rounded[1];
    }

    private function signedSum(int $delta, int $frameOfReference, int $width): int
    {
        $low = ($delta & 0xFFFF_FFFF) + ($frameOfReference & 0xFFFF_FFFF);

        if ($width === 4) {
            return ($low & 0x8000_0000) === 0 ? $low & 0xFFFF_FFFF : ($low & 0xFFFF_FFFF) - 0x1_0000_0000;
        }

        $high = (($delta >> 32) & 0xFFFF_FFFF) + (($frameOfReference >> 32) & 0xFFFF_FFFF) + ($low >> 32);

        return (($high & 0xFFFF_FFFF) << 32) | ($low & 0xFFFF_FFFF);
    }

    private function offset(string $body, int $index): int
    {
        if ((($index * 4) + 4) > strlen($body)) {
            throw new RuntimeException("Invalid ALP page: offset index {$index} out of bounds");
        }

        /** @var array{1: int} $offset */
        $offset = unpack('V', substr($body, $index * 4, 4));

        return $offset[1];
    }

    /**
     * @return array{storedSize: int, values: list<float>}
     */
    private function decodeVector(string $vector, int $width, int $numElements): array
    {
        $metadataSize = 4 + $width + 1;

        if (strlen($vector) < $metadataSize) {
            throw new RuntimeException(sprintf(
                'Invalid ALP page: vector metadata too short, expected at least %d bytes, got %d',
                $metadataSize,
                strlen($vector),
            ));
        }

        $exponent = ord($vector[0]);
        $factor = ord($vector[1]);
        /** @var array{1: int} $numExceptions */
        $numExceptions = unpack('v', substr($vector, 2, 2));
        $numExceptions = $numExceptions[1];
        $maxExponent = $width === 4 ? 10 : 18;

        if ($exponent > $maxExponent) {
            throw new RuntimeException("Invalid ALP page: exponent {$exponent} exceeds max {$maxExponent}");
        }

        if ($factor > $exponent) {
            throw new RuntimeException("Invalid ALP page: factor {$factor} exceeds exponent {$exponent}");
        }

        if ($numExceptions > $numElements) {
            throw new RuntimeException(
                "Invalid ALP page: num_exceptions {$numExceptions} exceeds vector num_elements {$numElements}",
            );
        }

        $bitWidth = ord($vector[4 + $width]);

        if ($bitWidth > ($width * 8)) {
            throw new RuntimeException('Invalid ALP page: bit width ' . $bitWidth . ' exceeds ' . ($width * 8));
        }

        $packedSize = intdiv(($bitWidth * $numElements) + 7, 8);
        $expectedSize = $metadataSize + $packedSize + ($numExceptions * 2) + ($numExceptions * $width);

        if (strlen($vector) < $expectedSize) {
            throw new RuntimeException(sprintf(
                'Invalid ALP page: vector data too short, expected at least %d bytes, got %d',
                $expectedSize,
                strlen($vector),
            ));
        }

        if (strlen($vector) > $expectedSize) {
            throw new RuntimeException(sprintf(
                'Invalid ALP page: vector data too long, expected %d bytes, got %d',
                $expectedSize,
                strlen($vector),
            ));
        }

        /** @var array{1: int} $frameOfReference */
        $frameOfReference = unpack($width === 4 ? 'l' : 'q', substr($vector, 4, $width));
        $values = [];

        foreach (unpack_bits(substr($vector, $metadataSize, $packedSize), $bitWidth, $numElements) as $delta) {
            $values[] = $this->decodeValue(
                $this->signedSum($delta, $frameOfReference[1], $width),
                $width,
                $exponent,
                $factor,
            );
        }

        $exceptionsStart = $metadataSize + $packedSize;

        for ($exception = 0; $exception < $numExceptions; $exception++) {
            /** @var array{1: int} $position */
            $position = unpack('v', substr($vector, $exceptionsStart + ($exception * 2), 2));

            if ($position[1] >= $numElements) {
                throw new RuntimeException(sprintf(
                    'Invalid ALP page: exception position %d out of bounds for vector length %d',
                    $position[1],
                    $numElements,
                ));
            }

            /** @var array{1: float} $value */
            $value = unpack(
                $width === 4 ? 'g' : 'e',
                substr($vector, $exceptionsStart + ($numExceptions * 2) + ($exception * $width), $width),
            );
            $values[$position[1]] = $value[1];
        }

        return ['storedSize' => $expectedSize, 'values' => $values];
    }
}
