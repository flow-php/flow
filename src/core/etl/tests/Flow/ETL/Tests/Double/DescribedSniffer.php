<?php

declare(strict_types=1);

namespace Flow\ETL\Tests\Double;

use Flow\ETL\Foundation\Describe\Describable;
use Flow\ETL\Foundation\Describe\Description;
use Flow\ETL\Foundation\Describe\Rebuild;
use Flow\ETL\Foundation\Progress;
use Flow\ETL\IO\Inference\ColumnTypes;
use Flow\ETL\IO\Inference\Sample;
use Flow\ETL\IO\Inference\Sniffer;
use Flow\Types\Type\Logical\InstanceOfTypeNarrower;
use RuntimeException;
use SensitiveParameter;

use function count;
use function Flow\Types\DSL\type_array;
use function Flow\Types\DSL\type_boolean;
use function Flow\Types\DSL\type_list;
use function Flow\Types\DSL\type_string;

// A value holding "\xE9" makes Task::of() throw JsonException: the units cross to a worker as JSON.
final class DescribedSniffer implements Describable, Sniffer
{
    public bool $closed = false;

    /**
     * @param list<string> $names
     * @param list<list<array<string, mixed>>> $units
     */
    public function __construct(
        private readonly array $names,
        private readonly array $units,
        private readonly bool $failing = false,
    ) {}

    public static function fromDescription(#[SensitiveParameter] array $data, Rebuild $rebuild): static
    {
        /** @var list<list<array<string, mixed>>> $units */
        $units = type_array()->assert($data['units'] ?? null);

        return new self(
            type_list(type_string())->assert($data['names'] ?? null),
            $units,
            type_boolean()->assert($data['failing'] ?? null),
        );
    }

    public function bytes(int $unit): int
    {
        return 100 * count($this->units[$unit]);
    }

    public function close(): void
    {
        $this->closed = true;
    }

    public function describe(): Description
    {
        return new Description(self::class, [
            'names' => $this->names,
            'units' => $this->units,
            'failing' => $this->failing,
        ]);
    }

    public function names(): array
    {
        return $this->names;
    }

    public function sniff(int $unit, ?int $rowBudget, Progress $progress): Sample
    {
        if ($this->failing) {
            throw new RuntimeException('sniff failed');
        }

        $columnTypes = ColumnTypes::sniff(
            $this->names,
            $this->units[$unit],
            $rowBudget,
            new InstanceOfTypeNarrower(),
            $progress,
        );

        return new Sample(
            $columnTypes->folded(),
            $this->bytes($unit),
            $rowBudget === null || $columnTypes->rows() < $rowBudget,
        );
    }

    public function parts(int $unit, int $targetBytes): array
    {
        if ($this->bytes($unit) <= $targetBytes || $this->units[$unit] === []) {
            return [new self($this->names, [$this->units[$unit]], $this->failing)];
        }

        return array_map(fn(array $row): self => new self($this->names, [[$row]], $this->failing), $this->units[$unit]);
    }

    public function units(): int
    {
        return count($this->units);
    }
}
