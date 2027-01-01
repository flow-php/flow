<?php

declare(strict_types=1);

namespace Flow\Parquet\Data;

use Flow\Parquet\Binary\ByteOrder;
use Flow\Parquet\BinaryWriter;
use Flow\Parquet\Exception\ValidationException;
use Flow\Parquet\ParquetFile\Schema\FlatColumn;
use Flow\Parquet\ParquetFile\Schema\LogicalType;
use Flow\Parquet\ParquetFile\Schema\PhysicalType;
use RuntimeException;

use function array_filter;
use function Flow\Parquet\Binary\encode_f32;
use function Flow\Parquet\Binary\encode_f64;
use function Flow\Parquet\Binary\encode_i32;
use function Flow\Parquet\Binary\encode_i64;
use function Flow\Parquet\Binary\encode_u32;
use function sprintf;
use function strlen;

final readonly class PlainValuesPacker
{
    public function __construct(
        private BinaryWriter $writer,
        private ByteOrder $byteOrder = ByteOrder::LITTLE_ENDIAN,
    ) {}

    /**
     * @param array<mixed> $values
     */
    public function packValues(FlatColumn $column, array $values): void
    {
        $values = array_filter($values, static fn(mixed $value) => $value !== null);

        switch ($column->type()) {
            case PhysicalType::BOOLEAN:
                /** @var array<bool> $values */
                $this->packBooleans($values);

                break;
            case PhysicalType::INT32:
                /** @var array<int, int> $values */
                $this->packInt32s($values);

                break;
            case PhysicalType::INT64:
                /** @var array<int, int> $values */
                $this->packInt64s($values);

                break;
            case PhysicalType::FLOAT:
                /** @var array<int, float> $values */
                $this->packFloats($values);

                break;
            case PhysicalType::DOUBLE:
                /** @var array<int, float> $values */
                $this->packDoubles($values);

                break;
            case PhysicalType::FIXED_LEN_BYTE_ARRAY:
                /** @var array<string> $values */
                $this->packFixedLenByteArrays($column, $values);

                break;
            case PhysicalType::BYTE_ARRAY:
                switch ($column->logicalType()?->name()) {
                    case LogicalType::JSON:
                    case LogicalType::STRING:
                        /** @var array<string> $values */
                        $this->packStrings($values);

                        break;
                    default:
                        /** @var array<string> $values */
                        $this->packByteArrays($values);

                        break;
                }

                break;

            default:
                throw new RuntimeException(
                    'Writing physical type "' . $column->type()->name . '" is not implemented yet',
                );
        }
    }

    /**
     * @param array<bool> $values
     */
    private function packBooleans(array $values): void
    {
        $bits = [];

        foreach ($values as $value) {
            $bits[] = $value ? 1 : 0;
        }
        $this->writer->writeBits($bits);
    }

    /**
     * @param array<string> $values
     */
    private function packByteArrays(array $values): void
    {
        foreach ($values as $value) {
            $this->writer->append(encode_u32($this->byteOrder, [strlen($value)]));
            $this->writer->append($value);
        }
    }

    /**
     * @param array<int, float> $doubles
     */
    private function packDoubles(array $doubles): void
    {
        $this->writer->append(encode_f64($this->byteOrder, $doubles));
    }

    /**
     * @param array<string> $values
     */
    private function packFixedLenByteArrays(FlatColumn $column, array $values): void
    {
        $length = (int) $column->typeLength();

        foreach ($values as $value) {
            if (strlen($value) !== $length) {
                throw new ValidationException(sprintf(
                    'Column "%s": a FIXED_LEN_BYTE_ARRAY(%d) value is %d bytes long',
                    $column->flatPath(),
                    $length,
                    strlen($value),
                ));
            }

            $this->writer->append($value);
        }
    }

    /**
     * @param array<int, float> $floats
     */
    private function packFloats(array $floats): void
    {
        $this->writer->append(encode_f32($this->byteOrder, $floats));
    }

    /**
     * @param array<int, int> $ints
     */
    private function packInt32s(array $ints): void
    {
        $this->writer->append(encode_i32($this->byteOrder, $ints));
    }

    /**
     * @param array<int, int> $ints
     */
    private function packInt64s(array $ints): void
    {
        $this->writer->append(encode_i64($this->byteOrder, $ints));
    }

    /**
     * @param array<string> $strings
     */
    private function packStrings(array $strings): void
    {
        foreach ($strings as $string) {
            $this->writer->append(encode_u32($this->byteOrder, [strlen($string)]));
            $this->writer->append($string);
        }
    }
}
