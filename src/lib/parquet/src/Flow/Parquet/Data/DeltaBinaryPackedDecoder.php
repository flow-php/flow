<?php

declare(strict_types=1);

namespace Flow\Parquet\Data;

use Flow\Parquet\BinaryReader\BinaryBufferReader;
use Flow\Parquet\Exception\InvalidArgumentException;
use Flow\Parquet\Exception\RuntimeException;
use Flow\Parquet\ParquetFile\Schema\PhysicalType;

use function array_map;
use function array_merge;
use function Flow\Parquet\Binary\unpack_bits;
use function ord;

final readonly class DeltaBinaryPackedDecoder
{
    private const int DEFAULT_BLOCK_SIZE = 128;

    private const int DEFAULT_MINIBLOCK_SIZE = 32;

    public function __construct(
        private int $blockSize = self::DEFAULT_BLOCK_SIZE,
        private int $miniblockSize = self::DEFAULT_MINIBLOCK_SIZE,
        private DeltaCalculator $deltaCalculator = new DeltaCalculator(),
        private ZigZag $zigzag = new ZigZag(),
        private PhysicalType $physicalType = PhysicalType::INT64,
    ) {
        if (($this->blockSize % 128) !== 0) {
            throw new InvalidArgumentException('Block size must be a multiple of 128');
        }

        if (($this->miniblockSize % 32) !== 0) {
            throw new InvalidArgumentException('Miniblock size must be a multiple of 32');
        }

        if (($this->blockSize % $this->miniblockSize) !== 0) {
            throw new InvalidArgumentException('Block size must be a multiple of miniblock size');
        }
    }

    /**
     * @return array<int>
     */
    public function decode(BinaryBufferReader $reader, int $valueCount): array
    {
        if ($valueCount === 0) {
            return [];
        }

        if ($reader->remainingLength()->bytes() === 0) {
            throw new RuntimeException('Cannot decode empty data when value count is greater than 0');
        }

        $header = $this->readHeader($reader);

        if ($header->totalValues !== $valueCount) {
            throw new RuntimeException("Value count mismatch: expected {$valueCount}, got {$header->totalValues}");
        }

        $values = $valueCount === 1
            ? [$header->firstValue]
            : $this->reconstructValues($header->firstValue, $this->readBlocks($reader, $valueCount - 1, $header));

        return (
            $this->physicalType === PhysicalType::INT32
                ? array_map($this->deltaCalculator->toInt32(...), $values)
                : $values
        );
    }

    /**
     * @return array<int>
     */
    private function readBlock(BinaryBufferReader $reader, int $blockDeltaCount, DeltaHeader $header): array
    {
        $minDelta = $this->readSignedLEB128($reader);

        // every block carries the header's count of bit widths, even when its last miniblocks hold no deltas
        $miniblockCount = $header->miniblockCount;

        $bitWidths = [];

        for ($i = 0; $i < $miniblockCount; $i++) {
            $bitWidths[] = ord($reader->readBytes(1));
        }

        $miniblocks = [];
        $deltasRead = 0;

        for (
            $miniblockIndex = 0;
            $miniblockIndex < $miniblockCount && $deltasRead < $blockDeltaCount;
            $miniblockIndex++
        ) {
            $bitWidth = $bitWidths[$miniblockIndex] ?? null;

            if ($bitWidth === null) {
                throw new RuntimeException('Missing bit width for miniblock index ' . $miniblockIndex);
            }
            $miniblockSize = intdiv($header->blockSize, $header->miniblockCount);

            $remainingDeltas = $blockDeltaCount - $deltasRead;
            $valuesToRead = min($miniblockSize, $remainingDeltas);

            if ($bitWidth === 0) {
                $miniblockDeltas = array_fill(0, max(0, $valuesToRead), 0);
            } else {
                $neededSize = (int) ceil(($valuesToRead * $bitWidth) / 8);
                $remainingSize = $reader->remainingLength()->bytes();

                if ($remainingSize < $neededSize) {
                    throw new RuntimeException(
                        "DELTA_BINARY_PACKED miniblock {$miniblockIndex} needs {$neededSize} bytes, {$remainingSize} are left",
                    );
                }

                $packedRaw = $reader->readBytes(min((int) ceil(($miniblockSize * $bitWidth) / 8), $remainingSize));
                $miniblockDeltas = unpack_bits($packedRaw, $bitWidth, $valuesToRead);
            }

            $actualDeltas = $this->deltaCalculator->calculateAbsoluteDeltas($miniblockDeltas, $minDelta);
            $miniblocks[] = $actualDeltas;
            $deltasRead += count($actualDeltas);
        }

        return array_slice(array_merge(...$miniblocks), 0, $blockDeltaCount);
    }

    /**
     * @return array<int>
     */
    private function readBlocks(BinaryBufferReader $reader, int $deltaCount, DeltaHeader $header): array
    {
        $blocks = [];
        $deltasRead = 0;

        while ($deltasRead < $deltaCount) {
            $remainingDeltas = $deltaCount - $deltasRead;
            $blockDeltaCount = min($header->blockSize, $remainingDeltas);

            $blockDeltas = $this->readBlock($reader, $blockDeltaCount, $header);
            $blocks[] = $blockDeltas;
            $deltasRead += count($blockDeltas);
        }

        return array_merge(...$blocks);
    }

    private function readHeader(BinaryBufferReader $reader): DeltaHeader
    {
        $blockSize = $this->readULEB128($reader);
        $miniblockCount = $this->readULEB128($reader);
        $totalValues = $this->readULEB128($reader);
        $firstValue = $this->readSignedLEB128($reader);

        return new DeltaHeader(
            blockSize: $blockSize,
            miniblockCount: $miniblockCount,
            totalValues: $totalValues,
            firstValue: $firstValue,
        );
    }

    private function readSignedLEB128(BinaryBufferReader $reader): int
    {
        return $this->zigzag->decode($reader->readVarInt());
    }

    private function readULEB128(BinaryBufferReader $reader): int
    {
        return $reader->readVarInt();
    }

    /**
     * @param array<int> $deltas
     *
     * @return array<int>
     */
    private function reconstructValues(int $firstValue, array $deltas): array
    {
        return $this->deltaCalculator->reconstructValues($firstValue, $deltas);
    }
}
