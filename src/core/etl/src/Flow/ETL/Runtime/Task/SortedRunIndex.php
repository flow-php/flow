<?php

declare(strict_types=1);

namespace Flow\ETL\Runtime\Task;

use Flow\ETL\Kernels\Sort\RunIndex;

use function Flow\Types\DSL\type_array;
use function Flow\Types\DSL\type_integer;

final readonly class SortedRunIndex
{
    public function __construct(
        public RunIndex $run,
        public int $sampled,
    ) {}

    /**
     * @param array<array-key, mixed> $data the shape of normalize()
     */
    public static function fromArray(array $data): self
    {
        return new self(
            RunIndex::fromArray(type_array()->assert($data['run'] ?? null)),
            type_integer()->assert($data['sampled'] ?? null),
        );
    }

    /**
     * @return array{run: array<string, mixed>, sampled: int}
     */
    public function normalize(): array
    {
        return ['run' => $this->run->normalize(), 'sampled' => $this->sampled];
    }
}
