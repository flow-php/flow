<?php

declare(strict_types=1);

namespace Flow\ETL\Runtime\Shuffle;

use Flow\ETL\Foundation\Describe\Description;
use Flow\ETL\Foundation\Describe\Rebuild;
use Flow\ETL\Kernels\Bucketing\HashBucketing;
use Flow\ETL\Operators\Join\HashJoin;
use Flow\ETL\Runtime\FlowContext;
use Flow\ETL\Runtime\Task\HashedInputs;
use Flow\ETL\Runtime\Task\HashPartition;
use Flow\ETL\Runtime\Task\PartitionedRows;
use Flow\ETL\Runtime\Task\TaskOutput;
use Flow\ETL\Storage\FilesystemRowsStorage;
use Flow\ETL\Values\Join\JoinType;
use Flow\Types\Type;
use SensitiveParameter;

use function array_sum;
use function array_values;
use function Flow\Types\DSL\type_from_array;
use function Flow\Types\DSL\type_integer;
use function Flow\Types\DSL\type_list;
use function Flow\Types\DSL\type_map;
use function Flow\Types\DSL\type_mixed;
use function Flow\Types\DSL\type_string;
use function ksort;
use function range;

final readonly class HashRouting implements Routing
{
    /**
     * @param list<string> $keys
     * @param array<int, Type<mixed>> $types key position => the type both join sides cast that key to
     */
    private function __construct(
        public array $keys,
        public int $shuffle,
        public array $types,
    ) {}

    /**
     * @param list<string> $keys
     * @param array<int, Type<mixed>> $types key position => the type both join sides cast that key to
     */
    public static function left(array $keys, array $types = []): self
    {
        return new self($keys, 0, $types);
    }

    /**
     * @param list<string> $keys
     * @param array<int, Type<mixed>> $types key position => the type both join sides cast that key to
     */
    public static function right(array $keys, array $types = []): self
    {
        return new self($keys, 1, $types);
    }

    public static function fromDescription(#[SensitiveParameter] array $data, Rebuild $rebuild): static
    {
        $types = [];

        foreach (type_map(type_integer(), type_map(type_string(), type_mixed()))->assert(
            $data['types'] ?? null,
        ) as $position => $type) {
            $types[$position] = type_from_array($type);
        }

        return new self(
            type_list(type_string())->assert($data['keys'] ?? null),
            type_integer()->assert($data['shuffle'] ?? null),
            $types,
        );
    }

    public function bucketsToRemove(BucketNames $names): array
    {
        return [];
    }

    public function describe(): ?Description
    {
        $types = [];

        foreach ($this->types as $position => $type) {
            $types[$position] = $type->normalize();
        }

        return new Description(self::class, [
            'keys' => $this->keys,
            'shuffle' => $this->shuffle,
            'types' => $types,
        ]);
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
        $inputs = [];

        foreach (range(0, $partitions - 1) as $bucket) {
            $ids = [];
            $sizes = [];

            foreach ($written as $side => $outcomes) {
                ksort($outcomes);
                $ids[$side] = [];
                $sizes[$side] = 0;

                foreach ($outcomes as $split => $outcome) {
                    $rows = PartitionedRows::fromArray($outcome)->rows[$bucket] ?? 0;

                    if ($rows > 0) {
                        $ids[$side][] = HashBucketing::id($names->shuffle($side), (string) $split, $bucket);
                        $sizes[$side] += $rows;
                    }
                }
            }

            $matches = match ($join?->type) {
                null => array_sum($sizes) > 0,
                JoinType::inner => ($sizes[0] ?? 0) > 0 && ($sizes[1] ?? 0) > 0,
                JoinType::left, JoinType::left_anti => ($sizes[0] ?? 0) > 0,
                JoinType::right => ($sizes[1] ?? 0) > 0,
            };

            if ($matches) {
                $inputs[] = new HashedInputs(array_values($ids), array_values($sizes), $join);
            }
        }

        return $inputs;
    }

    public function output(BucketNames $names, int $partitions, int $splits, int $split): TaskOutput
    {
        return new HashPartition($this->keys, $names->shuffle($this->shuffle), $partitions, $split, $this->types);
    }
}
