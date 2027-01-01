<?php

declare(strict_types=1);

namespace Flow\ETL\Runtime\Task;

use Flow\ETL\Foundation\Describe\Description;
use Flow\ETL\Foundation\Describe\Rebuild;
use Flow\ETL\Foundation\Exception\InvalidArgumentException;
use Flow\ETL\Functions\Reference\References;
use Flow\ETL\Kernels\Sort\RunIndex;
use Flow\ETL\Kernels\Sort\RunSample;
use Flow\ETL\Runtime\Executor\RunCounts;
use Flow\ETL\Storage\FilesystemRowsStorage;
use Flow\ETL\Storage\RowsStorage;
use Flow\ETL\Values\Column\Backend;
use Generator;
use SensitiveParameter;

use function array_values;
use function Flow\Types\DSL\type_integer;
use function Flow\Types\DSL\type_non_empty_string;
use function max;

final readonly class SortedRun implements TaskOutput
{
    /**
     * @param non-empty-string $namespace "range-<launch>"
     * @param int<1, max> $sample Bounds::sampleSize()
     */
    public function __construct(
        private References $refs,
        private string $namespace,
        private int $sample,
        private int $split = 0,
    ) {}

    public static function fromDescription(#[SensitiveParameter] array $data, Rebuild $rebuild): static
    {
        return new self(
            $rebuild->of($data['refs'] ?? null, References::class),
            type_non_empty_string()->assert($data['namespace'] ?? null),
            max(1, type_integer()->assert($data['sample'] ?? null)),
            type_integer()->assert($data['split'] ?? null),
        );
    }

    public function describe(): ?Description
    {
        return Description::compose(self::class, [
            'refs' => $this->refs,
            'namespace' => $this->namespace,
            'sample' => $this->sample,
            'split' => $this->split,
        ]);
    }

    public function collect(
        array $written,
        TaskCounts $counts,
        RowsStorage $storage,
        Backend $backend,
        ?RunCounts $run,
    ): Generator {
        yield from [];

        return false;
    }

    public function id(): string
    {
        return "{$this->namespace}-{$this->split}";
    }

    public function ids(): array
    {
        return [$this->id(), RunIndex::indexOf($this->id()), RunIndex::sampleOf($this->id())];
    }

    /**
     * @return array<string, mixed>
     */
    public function write(Generator $rows, RowsStorage $storage, Backend $backend): array
    {
        if (!$storage instanceof FilesystemRowsStorage) {
            throw new InvalidArgumentException('A sorted run is written to FilesystemBuckets, given: '
            . $storage::class);
        }

        $id = $this->id();
        $sample = new RunSample($this->sample, array_values($this->refs->names()), $backend);
        $written = 0;

        try {
            foreach ($rows as $batch) {
                if ($batch->isEmpty()) {
                    continue;
                }

                $storage->append($id, $batch);
                $sample->add($batch);
                $written += $batch->count();
            }
        } finally {
            $storage->close($id);
        }

        $sections = $storage->sections($id);

        foreach ($sections as $offset) {
            foreach ($storage->slice($id, max(0, $offset), 1) as $first) {
                $storage->append(RunIndex::indexOf($id), $first->select(...$this->refs->names()));
            }
        }

        $storage->close(RunIndex::indexOf($id));
        $sampled = $sample->count();

        if ($sampled > 0) {
            $storage->append(RunIndex::sampleOf($id), $sample->rows());
            $storage->close(RunIndex::sampleOf($id));
        }

        return new SortedRunIndex(new RunIndex($id, $sections, max(0, $written)), $sampled)->normalize();
    }
}
