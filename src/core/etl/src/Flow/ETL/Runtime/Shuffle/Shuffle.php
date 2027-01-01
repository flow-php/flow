<?php

declare(strict_types=1);

namespace Flow\ETL\Runtime\Shuffle;

use Flow\ETL\Foundation\Describe\Describable;
use Flow\ETL\Foundation\Describe\Description;
use Flow\ETL\Foundation\Describe\Rebuild;
use Flow\ETL\Foundation\Progress;
use Flow\ETL\Foundation\VoidProgress;
use Flow\ETL\Operators\Join\HashJoin;
use Flow\ETL\Operators\Processor;
use Flow\ETL\Operators\Processor\Distribution;
use Flow\ETL\Runtime\FlowContext;
use Flow\ETL\Runtime\Task\TaskInput;
use Flow\ETL\Storage\FilesystemRowsStorage;
use SensitiveParameter;

use function array_values;

final readonly class Shuffle implements Describable
{
    /**
     * @param list<Processor> $map
     * @param list<Processor> $reduce [] for a single routing whose handed-back rows are final
     * @param Progress $progress the parent's own stage of the split step, never described: workers report through theirs
     */
    public function __construct(
        public Routing $routing,
        public array $map = [],
        public array $reduce = [],
        public ?HashJoin $join = null,
        public ?Routing $right = null,
        public Progress $progress = new VoidProgress(),
    ) {}

    public static function fromDescription(#[SensitiveParameter] array $data, Rebuild $rebuild): static
    {
        return new self(
            $rebuild->of($data['routing'] ?? null, Routing::class),
            array_values($rebuild->all($data['map'] ?? null, Processor::class)),
            array_values($rebuild->all($data['reduce'] ?? null, Processor::class)),
            ($data['join'] ?? null) === null ? null : $rebuild->of($data['join'], HashJoin::class),
            ($data['right'] ?? null) === null ? null : $rebuild->of($data['right'], Routing::class),
        );
    }

    public static function of(Distribution $distribution, HashJoin|Processor $step): self
    {
        $types = $step instanceof HashJoin
            ? $step->expression->keys()?->types($step->leftSchema(), $step->rightSchema()) ?? []
            : [];

        return match (true) {
            $step instanceof HashJoin => new self(
                HashRouting::left($distribution->keys, $types),
                join: $step,
                right: HashRouting::right($distribution->rightKeys ?? [], $types),
                progress: $distribution->progress,
            ),
            $distribution->order !== [] => new self(
                new RangeRouting($distribution->order, $distribution->sort),
                [$step],
                progress: $distribution->progress,
            ),
            $distribution->keys === [] => new self(
                new ColumnsRouting(),
                [$distribution->partial ?? $step],
                [$distribution->final ?? $step],
                progress: $distribution->progress,
            ),
            default => new self(
                HashRouting::left($distribution->keys),
                $distribution->partial === null ? [] : [$distribution->partial],
                [$distribution->final ?? $step],
                progress: $distribution->progress,
            ),
        };
    }

    public function reducingAlso(Processor $step): self
    {
        return new self(
            $this->routing,
            $this->map,
            [...$this->reduce, $step],
            $this->join,
            $this->right,
            $this->progress,
        );
    }

    public function describe(): ?Description
    {
        return Description::compose(self::class, [
            'routing' => $this->routing,
            'map' => $this->map,
            'reduce' => $this->reduce,
            'join' => $this->join,
            'right' => $this->right,
        ]);
    }

    /**
     * @return non-empty-list<Routing> [left] or [left, right]
     */
    public function routings(): array
    {
        return $this->right === null ? [$this->routing] : [$this->routing, $this->right];
    }

    public function gathers(): bool
    {
        return $this->routing->handsBack() && $this->reduce !== [];
    }

    /**
     * @param list<array<int, array<array-key, mixed>>> $written per side, split index => normalized task output
     * @param int<1, max> $partitions
     *
     * @return list<TaskInput>
     */
    public function inputs(
        array $written,
        int $partitions,
        BucketNames $names,
        FilesystemRowsStorage $storage,
        FlowContext $context,
    ): array {
        return $this->routing->inputs($written, $partitions, $names, $storage, $context, $this->join);
    }
}
