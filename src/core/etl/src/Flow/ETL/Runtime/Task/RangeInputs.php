<?php

declare(strict_types=1);

namespace Flow\ETL\Runtime\Task;

use Flow\ETL\Foundation\Describe\Description;
use Flow\ETL\Foundation\Describe\Rebuild;
use Flow\ETL\Foundation\Exception\InvalidArgumentException;
use Flow\ETL\Foundation\NativePHPRandomValueGenerator;
use Flow\ETL\IO\Extractor\Signal;
use Flow\ETL\Kernels\Sort\ExternalSort;
use Flow\ETL\Kernels\Sort\ExternalSortConfig;
use Flow\ETL\Kernels\Sort\Merge\KWayMerge;
use Flow\ETL\Kernels\Sort\RunIndex;
use Flow\ETL\Kernels\Sort\RunRange;
use Flow\ETL\Runtime\FlowContext;
use Flow\ETL\Runtime\Worker\WorkerContext;
use Flow\ETL\Storage\FilesystemRowsStorage;
use Flow\ETL\Storage\RowsStorage;
use Flow\ETL\Values\BatchSize;
use Flow\ETL\Values\Memory\MemoryBudget;
use Flow\ETL\Values\Rows;
use Flow\ETL\Values\Sort\RowOrder;
use Flow\ETL\Values\Sort\SortColumn;
use Generator;
use SensitiveParameter;

use function array_map;
use function array_values;
use function Flow\Types\DSL\type_array;
use function Flow\Types\DSL\type_integer;
use function Flow\Types\DSL\type_list;
use function Flow\Types\DSL\type_string;
use function iterator_to_array;
use function max;

final readonly class RangeInputs implements TaskInput
{
    public const int MERGE_BATCH_SIZE = 65_536;

    /**
     * @param list<SortColumn> $columns
     * @param list<RunIndex> $runs ascending split order
     * @param int<0, max> $range reads [bound range-1, bound range)
     * @param int<1, max> $ranges
     */
    public function __construct(
        private array $columns,
        private array $runs,
        private string $boundsBucket,
        private int $range,
        private int $ranges,
        private ?ExternalSortConfig $sort = null,
    ) {}

    public static function fromDescription(#[SensitiveParameter] array $data, Rebuild $rebuild): static
    {
        return new self(
            array_values($rebuild->all($data['columns'] ?? null, SortColumn::class)),
            array_map(static fn(array $run): RunIndex => RunIndex::fromArray(
                $run,
            ), type_list(type_array())->assert($data['runs'] ?? null)),
            type_string()->assert($data['bounds_bucket'] ?? null),
            max(0, type_integer()->assert($data['range'] ?? null)),
            max(1, type_integer()->assert($data['ranges'] ?? null)),
            ($data['sort'] ?? null) === null ? null : $rebuild->of($data['sort'], ExternalSortConfig::class),
        );
    }

    public static function all(FilesystemRowsStorage $storage, string $bucket, FlowContext $context): ?Rows
    {
        $batches = iterator_to_array($storage->get($bucket), false);

        return $batches === [] ? null : Rows::concat($batches[0]->schema(), $context->backend(), ...$batches);
    }

    public function describe(): ?Description
    {
        return Description::compose(self::class, [
            'columns' => $this->columns,
            'runs' => array_map(static fn(RunIndex $run): array => $run->normalize(), $this->runs),
            'bounds_bucket' => $this->boundsBucket,
            'range' => $this->range,
            'ranges' => $this->ranges,
            'sort' => $this->sort,
        ]);
    }

    // every range reads every run, so the launch's finally removes them, not the parent per task
    public function ids(): array
    {
        return [];
    }

    public function source(WorkerContext $launch): null
    {
        return null;
    }

    /**
     * @throws InvalidArgumentException for a storage other than FilesystemRowsStorage: a run is read in slices
     *
     * @return Generator<int, Rows, null|Signal, null>
     */
    public function rows(RowsStorage $storage, FlowContext $context, WorkerContext $launch): Generator
    {
        if (!$storage instanceof FilesystemRowsStorage) {
            throw new InvalidArgumentException('A range is read from FilesystemBuckets, given: ' . $storage::class);
        }

        $backend = $context->backend();
        $streams = $this->streams($storage, $context);
        $merged = $this->sort === null
            ? new KWayMerge($this->columns, $backend, new BatchSize(self::MERGE_BATCH_SIZE))->merge(array_map(
                static fn(Generator $stream): Generator => ExternalSort::coalesced(
                    $stream,
                    ExternalSort::MERGE_CURSOR_ROWS,
                    $backend,
                ),
                $streams,
            ))
            : ExternalSort::of($this->columns, $this->sort, new NativePHPRandomValueGenerator())->merge(
                $streams,
                $backend,
                MemoryBudget::of($backend, $this->sort->bucketing->memoryLimit),
                new BatchSize(self::MERGE_BATCH_SIZE),
            );

        foreach ($merged as $batch) {
            $signal = yield $batch;

            if ($signal === Signal::STOP) {
                return null;
            }
        }

        return null;
    }

    /**
     * @return list<Generator<Rows>>
     */
    public function streams(FilesystemRowsStorage $storage, FlowContext $context): array
    {
        $bounds = self::all($storage, $this->boundsBucket, $context);
        $range = new RunRange(
            new RowOrder($this->columns),
            $this->range > 0 ? $bounds?->slice($this->range - 1, 1) : null,
            $this->range < ($this->ranges - 1) ? $bounds?->slice($this->range, 1) : null,
        );
        $streams = [];

        foreach ($this->runs as $run) {
            $firsts = self::all($storage, $run->index(), $context);
            $streams[] = $range->rows($storage->slice(
                $run->run,
                $firsts === null ? 0 : max(0, $range->startOffset($firsts, $run->sections)),
            ));
        }

        return $streams;
    }
}
