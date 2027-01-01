<?php

declare(strict_types=1);

namespace Flow\ETL\Tests\Context;

use Flow\ETL\Foundation\Describe\Describable;
use Flow\ETL\Foundation\NativePHPRandomValueGenerator;
use Flow\ETL\Foundation\VoidProgress;
use Flow\ETL\Functions\AggregatingFunction;
use Flow\ETL\IO\Extractor\File\FileSplit;
use Flow\ETL\IO\Loader;
use Flow\ETL\Operators\GroupBy;
use Flow\ETL\Operators\GroupBy\Aggregators;
use Flow\ETL\Operators\Processor\GroupByAggregationProcessor;
use Flow\ETL\Operators\Transformer;
use Flow\ETL\Operators\Transformer\ScalarFunctionTransformer;
use Flow\ETL\Planning\Physical\PipelineSteps;
use Flow\ETL\Runtime\Shuffle\Shuffle;
use Flow\ETL\Runtime\Task\HandBack;
use Flow\ETL\Runtime\Task\HashedInputs;
use Flow\ETL\Runtime\Task\PipelineTask;
use Flow\ETL\Runtime\Task\SplitInput;
use Flow\ETL\Runtime\Task\TaskOutput;
use Flow\ETL\Runtime\Worker\WorkerContext;
use Flow\ETL\Storage\MemoryRowsStorage;
use Flow\ETL\Storage\RowsStorage;
use Flow\ETL\Values\Column\PhpBackend;
use Flow\Filesystem\Path;
use LogicException;

use function array_map;
use function Flow\ETL\DSL\array_to_rows;
use function Flow\ETL\DSL\hash_group_by;
use function Flow\ETL\DSL\int_schema;
use function Flow\ETL\DSL\lit;
use function Flow\ETL\DSL\ref;
use function Flow\ETL\DSL\refs;
use function Flow\ETL\DSL\schema;
use function Flow\ETL\DSL\sum;
use function Flow\Filesystem\DSL\path;
use function Flow\Floe\DSL\from_floe;
use function Flow\Types\DSL\type_instance_of;
use function range;

final class PipelineTasks
{
    /**
     * @param list<Loader|Transformer> $steps
     */
    public static function over(
        Path $file,
        array $steps,
        RowsStorage&Describable $storage,
        ?string $bucket,
    ): PipelineTask {
        return new PipelineTask(
            new SplitInput(0, new FileSplit($file, 0, null)),
            new PipelineSteps($steps),
            new HandBack($bucket),
            $storage,
            new VoidProgress(),
        );
    }

    /**
     * @param list<Loader|Transformer> $steps
     */
    public static function shuffled(
        Path $file,
        array $steps,
        RowsStorage&Describable $storage,
        TaskOutput $output,
        ?Shuffle $map,
    ): PipelineTask {
        return new PipelineTask(
            new SplitInput(0, new FileSplit($file, 0, null)),
            new PipelineSteps([...$steps, ...($map->map ?? [])]),
            $output,
            $storage,
            new VoidProgress(),
        );
    }

    public static function launch(Path $file, int $batchSize = 5): WorkerContext
    {
        return WorkerContext::readOnly()->withReaders([from_floe($file)->withBatchSize($batchSize)->reader()]);
    }

    public static function oddShuffle(AggregatingFunction ...$aggregations): Shuffle
    {
        $processor = type_instance_of(GroupByAggregationProcessor::class)->assert(new GroupByAggregationProcessor(
            new GroupBy(refs('odd'), new Aggregators(...$aggregations === [] ? [sum(ref('id'))] : $aggregations)),
            hash_group_by()->storage(new MemoryRowsStorage())->build(path('memory://spill'), new PhpBackend()),
            new NativePHPRandomValueGenerator(),
        )->bind(schema(int_schema('id'), int_schema('odd')))->step);

        return Shuffle::of(
            $processor->distribution() ?? throw new LogicException('A bound group by distributes'),
            $processor,
        );
    }

    public static function partials(Shuffle $shuffle, RowsStorage $storage): HashedInputs
    {
        $rows = 0;

        foreach ([0 => range(1, 10), 1 => range(11, 20)] as $split => $ids) {
            $partials = GroupByContext::batches(array_to_rows(
                array_map(static fn(int $id): array => ['id' => $id, 'odd' => $id % 2], $ids),
                schema(int_schema('id'), int_schema('odd')),
            ));

            foreach ($shuffle->map as $processor) {
                $partials = $processor->process($partials, new PhpBackend());
            }

            foreach ($partials as $partial) {
                $storage->append("shuffle-r-0-{$split}-3", $partial);
                $rows += $partial->count();
            }

            $storage->close("shuffle-r-0-{$split}-3");
        }

        return new HashedInputs([['shuffle-r-0-0-3', 'shuffle-r-0-1-3']], [$rows]);
    }

    public static function odd(): ScalarFunctionTransformer
    {
        return new ScalarFunctionTransformer('odd', ref('id')->mod(lit(2)));
    }
}
