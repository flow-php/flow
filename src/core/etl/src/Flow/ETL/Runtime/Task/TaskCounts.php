<?php

declare(strict_types=1);

namespace Flow\ETL\Runtime\Task;

use function Flow\Types\DSL\type_boolean;
use function Flow\Types\DSL\type_integer;
use function max;

final readonly class TaskCounts
{
    /**
     * @param int<0, max> $sourceRows
     * @param int<0, max> $outputRows
     */
    public function __construct(
        public int $sourceRows,
        public bool $complete,
        public int $outputRows,
        public bool $limitReached,
    ) {}

    /**
     * @param array<array-key, mixed> $data the shape of normalize()
     */
    public static function fromArray(array $data): self
    {
        return new self(
            max(0, type_integer()->assert($data['source_rows'] ?? null)),
            type_boolean()->assert($data['complete'] ?? null),
            max(0, type_integer()->assert($data['output_rows'] ?? null)),
            type_boolean()->assert($data['limit_reached'] ?? null),
        );
    }

    /**
     * @return array{source_rows: int, complete: bool, output_rows: int, limit_reached: bool}
     */
    public function normalize(): array
    {
        return [
            'source_rows' => $this->sourceRows,
            'complete' => $this->complete,
            'output_rows' => $this->outputRows,
            'limit_reached' => $this->limitReached,
        ];
    }
}
