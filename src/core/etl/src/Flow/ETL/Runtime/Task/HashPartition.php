<?php

declare(strict_types=1);

namespace Flow\ETL\Runtime\Task;

use Flow\ETL\Foundation\Describe\Description;
use Flow\ETL\Foundation\Describe\Rebuild;
use Flow\ETL\Foundation\NativePHPRandomValueGenerator;
use Flow\ETL\Kernels\Bucketing\HashBucketing;
use Flow\ETL\Runtime\Executor\RunCounts;
use Flow\ETL\Storage\RowsStorage;
use Flow\ETL\Values\Column\Backend;
use Flow\ETL\Values\Grouping\KeyEncoder;
use Flow\Types\Type;
use Generator;
use SensitiveParameter;

use function Flow\Types\DSL\type_from_array;
use function Flow\Types\DSL\type_integer;
use function Flow\Types\DSL\type_list;
use function Flow\Types\DSL\type_map;
use function Flow\Types\DSL\type_mixed;
use function Flow\Types\DSL\type_non_empty_string;
use function Flow\Types\DSL\type_string;
use function max;
use function range;

final readonly class HashPartition implements TaskOutput
{
    /**
     * @param list<string> $by
     * @param non-empty-string $namespace "shuffle-<launch>-<side>"
     * @param int<1, max> $partitions
     * @param array<int, Type<mixed>> $types key position => the type that key is cast to
     */
    public function __construct(
        private array $by,
        private string $namespace,
        private int $partitions,
        private int $split = 0,
        private array $types = [],
    ) {}

    public static function fromDescription(#[SensitiveParameter] array $data, Rebuild $rebuild): static
    {
        $types = [];

        foreach (type_map(type_integer(), type_map(type_string(), type_mixed()))->assert(
            $data['types'] ?? null,
        ) as $position => $type) {
            $types[$position] = type_from_array($type);
        }

        return new self(
            type_list(type_string())->assert($data['by'] ?? null),
            type_non_empty_string()->assert($data['namespace'] ?? null),
            max(1, type_integer()->assert($data['partitions'] ?? null)),
            type_integer()->assert($data['split'] ?? null),
            $types,
        );
    }

    public function describe(): ?Description
    {
        $types = [];

        foreach ($this->types as $position => $type) {
            $types[$position] = $type->normalize();
        }

        return Description::compose(self::class, [
            'by' => $this->by,
            'namespace' => $this->namespace,
            'partitions' => $this->partitions,
            'split' => $this->split,
            'types' => $types,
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

    public function ids(): array
    {
        $ids = [];

        foreach (range(0, $this->partitions - 1) as $bucket) {
            $ids[] = HashBucketing::id($this->namespace, (string) $this->split, $bucket);
        }

        return $ids;
    }

    public function bucketing(): HashBucketing
    {
        return new HashBucketing(
            new KeyEncoder($this->by, $this->types),
            $this->partitions,
            new NativePHPRandomValueGenerator(),
            $this->namespace,
            8,
        );
    }

    /**
     * @return array<string, mixed>
     */
    public function write(Generator $rows, RowsStorage $storage, Backend $backend): array
    {
        $written = [];

        foreach ($this->bucketing()->bucketize($rows, $storage, $backend, (string) $this->split) as $bucket) {
            $written[$bucket->index] = $bucket->totalRows;
            $storage->close($bucket->id);
        }

        return new PartitionedRows($written)->normalize();
    }
}
