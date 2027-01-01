<?php

declare(strict_types=1);

namespace Flow\ETL\Runtime\Task;

use Flow\ETL\Foundation\Describe\Description;
use Flow\ETL\Foundation\Describe\Rebuild;
use Flow\ETL\Foundation\Exception\InvalidLogicException;
use Flow\ETL\IO\Extractor\Signal;
use Flow\ETL\Kernels\HashJoin\JoinSide;
use Flow\ETL\Kernels\HashJoin\NullKeyFilter;
use Flow\ETL\Operators\Join\HashJoin;
use Flow\ETL\Runtime\FlowContext;
use Flow\ETL\Runtime\Worker\WorkerContext;
use Flow\ETL\Storage\RowsStorage;
use Flow\ETL\Values\Column\Backend;
use Flow\ETL\Values\Join\Side;
use Flow\ETL\Values\Rows;
use Generator;
use SensitiveParameter;

use function array_merge;
use function count;
use function Flow\Types\DSL\type_integer;
use function Flow\Types\DSL\type_list;
use function Flow\Types\DSL\type_string;

final readonly class HashedInputs implements TaskInput
{
    /**
     * @param list<list<string>> $ids per side, ascending split order
     * @param list<int> $sizes per side
     */
    public function __construct(
        private array $ids,
        private array $sizes,
        private ?HashJoin $join = null,
    ) {}

    public static function fromDescription(#[SensitiveParameter] array $data, Rebuild $rebuild): static
    {
        return new self(
            type_list(type_list(type_string()))->assert($data['ids'] ?? null),
            type_list(type_integer())->assert($data['sizes'] ?? null),
            ($data['join'] ?? null) === null ? null : $rebuild->of($data['join'], HashJoin::class),
        );
    }

    public function describe(): ?Description
    {
        return Description::compose(self::class, ['ids' => $this->ids, 'sizes' => $this->sizes, 'join' => $this->join]);
    }

    public function ids(): array
    {
        return array_merge(...$this->ids);
    }

    public function source(WorkerContext $launch): null
    {
        return null;
    }

    /**
     * @return Generator<int, Rows, null|Signal, null>
     */
    public function joined(HashJoin $join, RowsStorage $storage, Backend $backend): Generator
    {
        $keys = $join->expression->keys();
        $buildLeft = ($this->sizes[0] ?? 0) < ($this->sizes[1] ?? 0);
        $left = $keys !== null && $join->type->dropsNullKeys(Side::left)
            ? new NullKeyFilter($keys->left)->rows($this->side(0, $storage))
            : $this->side(0, $storage);
        $right = $keys !== null && $join->type->dropsNullKeys(Side::right)
            ? new NullKeyFilter($keys->right)->rows($this->side(1, $storage))
            : $this->side(1, $storage);
        yield from $join->joined(
            $backend,
            JoinSide::of($left, $join->leftSchema()),
            JoinSide::of($right, $join->rightSchema()),
            buildLeft: $buildLeft,
        );

        return null;
    }

    public function rows(RowsStorage $storage, FlowContext $context, WorkerContext $launch): Generator
    {
        if (count($this->ids) === 2) {
            yield from $this->joined(
                $this->join ?? throw InvalidLogicException::because('Two sides of a bucket are joined'),
                $storage,
                $context->backend(),
            );

            return null;
        }

        foreach ($this->side(0, $storage) as $batch) {
            $signal = yield $batch;

            if ($signal === Signal::STOP) {
                return null;
            }
        }

        return null;
    }

    /**
     * @return Generator<Rows>
     */
    public function side(int $side, RowsStorage $storage): Generator
    {
        foreach ($this->ids[$side] ?? [] as $id) {
            yield from $storage->get($id);
        }
    }
}
