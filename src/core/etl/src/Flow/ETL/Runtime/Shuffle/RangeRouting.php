<?php

declare(strict_types=1);

namespace Flow\ETL\Runtime\Shuffle;

use Flow\ETL\Foundation\Describe\Description;
use Flow\ETL\Foundation\Describe\Rebuild;
use Flow\ETL\Foundation\Exception\InvalidArgumentException;
use Flow\ETL\Functions\Reference\References;
use Flow\ETL\Kernels\Sort\Bounds;
use Flow\ETL\Kernels\Sort\ExternalSortConfig;
use Flow\ETL\Operators\Join\HashJoin;
use Flow\ETL\Runtime\FlowContext;
use Flow\ETL\Runtime\Task\RangeInputs;
use Flow\ETL\Runtime\Task\SortedRun;
use Flow\ETL\Runtime\Task\SortedRunIndex;
use Flow\ETL\Runtime\Task\TaskOutput;
use Flow\ETL\Storage\FilesystemRowsStorage;
use Flow\ETL\Values\Sort\SortColumn;
use SensitiveParameter;

use function array_map;
use function array_values;
use function ksort;
use function max;
use function range;

final readonly class RangeRouting implements Routing
{
    /**
     * @param non-empty-list<SortColumn> $order
     */
    public function __construct(
        public array $order,
        public ?ExternalSortConfig $sort = null,
    ) {}

    public static function fromDescription(#[SensitiveParameter] array $data, Rebuild $rebuild): static
    {
        $order = array_values($rebuild->all($data['order'] ?? null, SortColumn::class));

        return new self(
            $order === [] ? throw InvalidArgumentException::because('A range routing needs an order') : $order,
            ($data['sort'] ?? null) === null ? null : $rebuild->of($data['sort'], ExternalSortConfig::class),
        );
    }

    public function bucketsToRemove(BucketNames $names): array
    {
        return [$names->bounds()];
    }

    public function describe(): ?Description
    {
        return Description::compose(self::class, ['order' => $this->order, 'sort' => $this->sort]);
    }

    public function handsBack(): bool
    {
        return false;
    }

    public function inputs(
        array $written,
        int $partitions,
        BucketNames $names,
        FilesystemRowsStorage $storage,
        FlowContext $context,
        ?HashJoin $join = null,
    ): array {
        $runs = [];

        foreach ($written[0] ?? [] as $split => $outcome) {
            $runs[$split] = SortedRunIndex::fromArray($outcome);
        }

        ksort($runs);
        $samples = [];
        $weights = [];
        $indexes = [];

        foreach ($runs as $outcome) {
            $indexes[] = $outcome->run;

            if ($outcome->sampled === 0 || $outcome->run->rows === 0) {
                continue;
            }

            $sample = RangeInputs::all($storage, $outcome->run->sample(), $context);

            if ($sample !== null) {
                $samples[] = $sample;
                $weights[] = $outcome->run->rows / $outcome->sampled;
            }
        }

        $bounds = new Bounds($this->order, $context->backend())->of($samples, $weights, $partitions);
        $boundsBucket = $names->bounds();

        if (!$bounds->isEmpty()) {
            $storage->append($boundsBucket, $bounds);
            $storage->close($boundsBucket);
        }

        foreach ($runs as $outcome) {
            $storage->remove($outcome->run->sample());
        }

        $inputs = [];
        $ranges = max(1, $bounds->count() + 1);

        foreach (range(0, $ranges - 1) as $range) {
            $inputs[] = new RangeInputs($this->order, $indexes, $boundsBucket, max(0, $range), $ranges, $this->sort);
        }

        return $inputs;
    }

    public function output(BucketNames $names, int $partitions, int $splits, int $split): TaskOutput
    {
        return new SortedRun(
            References::init(...array_map(static fn(SortColumn $column): string => $column->name, $this->order)),
            $names->range(),
            Bounds::sampleSize($partitions, $splits),
            $split,
        );
    }
}
