<?php

declare(strict_types=1);

namespace Flow\Parquet\Writer\PageBuilder;

use DateTimeInterface;
use Flow\Parquet\Exception\RuntimeException;
use Flow\Parquet\ParquetFile\Schema\FlatColumn;
use Flow\Parquet\ParquetFile\Schema\LogicalType;
use Flow\Parquet\ParquetFile\Schema\PhysicalType;

use function count;
use function is_int;
use function is_string;
use function pack;
use function serialize;

final class Dictionary
{
    /**
     * @var array<int|string, int>
     */
    private array $keys = [];

    /**
     * @var list<mixed>
     */
    private array $values = [];

    public function __construct(
        private readonly FlatColumn $column,
    ) {}

    public function count(): int
    {
        return count($this->values);
    }

    /**
     * @param array<null|bool|float|int|object|string> $values
     *
     * @return list<int> the dictionary index of each non-null value, in order
     */
    public function intern(array $values): array
    {
        return match ($this->column->type()) {
            PhysicalType::FLOAT, PhysicalType::DOUBLE => $this->internFloats($values),
            PhysicalType::INT32,
            PhysicalType::INT64,
            PhysicalType::BYTE_ARRAY,
            PhysicalType::FIXED_LEN_BYTE_ARRAY,
                => match ($this->column->logicalType()?->name()) {
                LogicalType::DATE, LogicalType::TIME, LogicalType::TIMESTAMP => $this->internObjects($values),
                default => $this->internScalars($values),
            },
            default => throw new RuntimeException(
                'Column "'
                . $this->column->flatPath()
                . '" of type '
                . $this->column->type()->name
                . ' cannot be dictionary encoded, set its Option::COLUMNS_ENCODINGS entry to Encodings::PLAIN',
            ),
        };
    }

    /**
     * @return list<mixed>
     */
    public function values(): array
    {
        return $this->values;
    }

    private function add(mixed $value): int
    {
        $this->values[] = $value;

        return count($this->values) - 1;
    }

    /**
     * @param array<null|bool|float|int|object|string> $values
     *
     * @return list<int>
     */
    private function internFloats(array $values): array
    {
        $indices = [];

        foreach ($values as $value) {
            if ($value === null) {
                continue;
            }

            /** @var float|int $value */
            $indices[] = $this->keys[pack('E', $value)] ??= $this->add($value);
        }

        return $indices;
    }

    /**
     * @param array<null|bool|float|int|object|string> $values
     *
     * @return list<int>
     */
    private function internObjects(array $values): array
    {
        $indices = [];

        foreach ($values as $value) {
            if ($value === null) {
                continue;
            }

            $key = $value instanceof DateTimeInterface ? $value->format('U u') : serialize($value);
            $indices[] = $this->keys[$key] ??= $this->add($value);
        }

        return $indices;
    }

    /**
     * @param array<null|bool|float|int|object|string> $values
     *
     * @return list<int>
     */
    private function internScalars(array $values): array
    {
        $indices = [];

        foreach ($values as $value) {
            if ($value === null) {
                continue;
            }

            // a value of another type is refused by the packer, serialize only keeps its key from truncating
            $key = is_int($value) || is_string($value) ? $value : serialize($value);
            $indices[] = $this->keys[$key] ??= $this->add($value);
        }

        return $indices;
    }
}
