<?php

declare(strict_types=1);

namespace Flow\ETL\Kernels\Sort;

use function Flow\Types\DSL\type_integer;
use function Flow\Types\DSL\type_list;
use function Flow\Types\DSL\type_string;

final readonly class RunIndex
{
    /**
     * @param list<int> $sections
     */
    public function __construct(
        public string $run,
        public array $sections,
        public int $rows,
    ) {}

    /**
     * @param array<array-key, mixed> $data the shape of normalize()
     */
    public static function fromArray(array $data): self
    {
        return new self(
            type_string()->assert($data['run'] ?? null),
            type_list(type_integer())->assert($data['sections'] ?? null),
            type_integer()->assert($data['rows'] ?? null),
        );
    }

    public static function indexOf(string $run): string
    {
        return $run . '-index';
    }

    public static function sampleOf(string $run): string
    {
        return $run . '-sample';
    }

    public function index(): string
    {
        return self::indexOf($this->run);
    }

    /**
     * @return array{run: string, sections: list<int>, rows: int}
     */
    public function normalize(): array
    {
        return ['run' => $this->run, 'sections' => $this->sections, 'rows' => $this->rows];
    }

    public function sample(): string
    {
        return self::sampleOf($this->run);
    }
}
