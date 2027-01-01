<?php

declare(strict_types=1);

namespace Flow\ETL\Runtime\Task;

use Flow\ETL\Foundation\Describe\Description;
use Flow\ETL\Foundation\Describe\Rebuild;
use Flow\ETL\Foundation\Exception\InvalidArgumentException;
use Flow\ETL\Functions\ScalarFunction;
use Flow\ETL\IO\CorruptedRecordsRouter;
use Flow\ETL\IO\Extractor\Criteria;
use Flow\ETL\IO\Extractor\File\FileSplit;
use Flow\ETL\IO\Extractor\Reader;
use Flow\ETL\IO\Loader;
use Flow\ETL\Runtime\Executor\AdoptedBatches;
use Flow\ETL\Runtime\FlowContext;
use Flow\ETL\Runtime\Worker\WorkerContext;
use Flow\ETL\Storage\RowsStorage;
use Generator;
use SensitiveParameter;
use Throwable;

use function array_values;
use function Flow\Types\DSL\type_integer;
use function Flow\Types\DSL\type_list;
use function Flow\Types\DSL\type_optional;
use function Flow\Types\DSL\type_string;
use function max;

final readonly class SplitInput implements TaskInput
{
    /**
     * @param int<0, max> $reader the shared reader's key in the launch context
     * @param null|int<1, max> $limit
     * @param list<ScalarFunction> $conjuncts
     * @param null|list<string> $columns
     */
    public function __construct(
        private int $reader,
        private FileSplit $split,
        private ?Loader $rejects = null,
        private ?int $limit = null,
        private array $conjuncts = [],
        private ?array $columns = null,
    ) {}

    public static function fromDescription(#[SensitiveParameter] array $data, Rebuild $rebuild): static
    {
        $limit = type_optional(type_integer())->assert($data['limit'] ?? null);

        return new self(
            max(0, type_integer()->assert($data['reader'] ?? null)),
            $rebuild->of($data['split'] ?? null, FileSplit::class),
            ($data['rejects'] ?? null) === null ? null : $rebuild->of($data['rejects'], Loader::class),
            $limit === null ? null : max(1, $limit),
            array_values($rebuild->all($data['conjuncts'] ?? null, ScalarFunction::class)),
            type_optional(type_list(type_string()))->assert($data['columns'] ?? null),
        );
    }

    public function describe(): ?Description
    {
        return Description::compose(self::class, [
            'reader' => $this->reader,
            'split' => $this->split,
            'rejects' => $this->rejects,
            'limit' => $this->limit,
            'conjuncts' => $this->conjuncts,
            'columns' => $this->columns,
        ]);
    }

    public function ids(): array
    {
        return [];
    }

    public function source(WorkerContext $launch): Reader
    {
        $shared = $launch->reader($this->reader);

        if ($this->rejects === null) {
            return $shared;
        }

        if (!$shared instanceof CorruptedRecordsRouter) {
            throw new InvalidArgumentException(
                'A split with its own corrupted-records loader needs a reader that routes them',
            );
        }

        return $shared->withCorruptedRecords($this->rejects);
    }

    // never return the Throwable itself: its trace holds this generator, a cycle that keeps the launch alive until GC
    public function rows(RowsStorage $storage, FlowContext $context, WorkerContext $launch): Generator
    {
        $criteria = new Criteria(
            $this->limit,
            conjuncts: $this->conjuncts,
            columns: $this->columns,
        )->withSplit($this->split);
        $batches = new AdoptedBatches($context->backend(), $criteria)->of($this->source($launch)->extract(
            $context->backend(),
            $criteria,
        ));

        try {
            yield from $batches;
        } catch (Throwable $e) {
            return ['class' => $e::class, 'output' => Result::output($e)];
        }

        return null;
    }
}
