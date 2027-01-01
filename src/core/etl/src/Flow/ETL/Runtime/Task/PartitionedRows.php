<?php

declare(strict_types=1);

namespace Flow\ETL\Runtime\Task;

use function Flow\Types\DSL\type_integer;
use function Flow\Types\DSL\type_map;

final readonly class PartitionedRows
{
    /**
     * @param array<int, int> $rows bucket index => rows
     */
    public function __construct(
        public array $rows,
    ) {}

    /**
     * @param array<array-key, mixed> $data the shape of normalize()
     */
    public static function fromArray(array $data): self
    {
        return new self(type_map(type_integer(), type_integer())->assert($data['rows'] ?? null));
    }

    /**
     * @return array{rows: array<int, int>} int keys survive JSON: PHP turns numeric string keys back into ints
     */
    public function normalize(): array
    {
        return ['rows' => $this->rows];
    }
}
