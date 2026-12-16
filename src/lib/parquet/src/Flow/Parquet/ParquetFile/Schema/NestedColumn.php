<?php

declare(strict_types=1);

namespace Flow\Parquet\ParquetFile\Schema;

use Flow\Parquet\Exception\InvalidArgumentException;
use Flow\Parquet\ThriftModel\SchemaElement;

use function array_filter;
use function array_merge;
use function array_reverse;
use function array_values;
use function count;
use function explode;
use function implode;

final class NestedColumn implements Column
{
    private ?bool $cachedIsList = null;

    private ?bool $cachedIsMap = null;

    private ?Column $cachedListElement = null;

    private ?FlatColumn $cachedMapKeyColumn = null;

    private ?Column $cachedMapValueColumn = null;

    private ?string $flatPath = null;

    private ?int $maxDefinitionsLevel = null;

    private ?int $maxRepetitionsLevel = null;

    private ?self $parent = null;

    private ?Repetitions $repetitions = null;

    /**
     * @param array<Column> $children
     */
    public function __construct(
        private readonly string $name,
        private ?Repetition $repetition,
        private readonly array $children,
        private readonly ?ConvertedType $convertedType = null,
        private readonly ?LogicalType $logicalType = null,
        public readonly bool $schemaRoot = false,
    ) {
        foreach ($children as $child) {
            $child->setParent($this);
        }
    }

    /**
     * @param array<Column> $columns
     */
    public static function create(string $name, array $columns): self
    {
        return new self($name, Repetition::OPTIONAL, $columns);
    }

    /**
     * @param array<Column> $children
     */
    public static function fromThrift(SchemaElement $schemaElement, array $children): self
    {
        return new self(
            $schemaElement->name ?? throw InvalidArgumentException::missingThriftField(
                'SchemaElement',
                'name',
                'file footer',
            ),
            $schemaElement->repetition_type !== null ? Repetition::from($schemaElement->repetition_type) : null,
            $children,
            $schemaElement->converted_type !== null ? ConvertedType::from($schemaElement->converted_type) : null,
            $schemaElement->logicalType !== null ? LogicalType::fromThrift($schemaElement->logicalType) : null,
        );
    }

    public static function list(string $name, ListElement $element, Repetition $repetition = Repetition::OPTIONAL): self
    {
        return new self(
            $name,
            $repetition,
            [
                new self('list', Repetition::REPEATED, [$element->element]),
            ],
            ConvertedType::LIST,
            new LogicalType(LogicalType::LIST),
        );
    }

    public static function map(
        string $name,
        MapKey $key,
        MapValue $value,
        Repetition $repetition = Repetition::OPTIONAL,
    ): self {
        return new self(
            $name,
            $repetition,
            [
                new self('key_value', Repetition::REPEATED, [
                    $key->key,
                    $value->value,
                ]),
            ],
            ConvertedType::MAP,
            new LogicalType(LogicalType::MAP),
        );
    }

    /**
     * @param array<Column> $children
     */
    public static function schemaRoot(string $name, array $children): self
    {
        return new self($name, Repetition::REQUIRED, $children, null, null, true);
    }

    /**
     * @param array<Column> $children
     */
    public static function struct(string $name, array $children, Repetition $repetition = Repetition::OPTIONAL): self
    {
        return new self($name, $repetition, $children);
    }

    /**
     * @param array<Column> $children
     */
    public static function structure(string $name, array $children, Repetition $repetition = Repetition::OPTIONAL): self
    {
        return new self($name, $repetition, $children);
    }

    public function __debugInfo(): array
    {
        return [
            'name' => $this->name,
            'type' => 'nested_column',
            'flat_path' => $this->flatPath(),
            'parent' => $this->parent
                ? [
                    'name' => $this->parent->name(),
                    'flat_path' => $this->parent->flatPath(),
                ] : null,
            'physical_type' => $this->type()?->name,
            'logical_type' => $this->logicalType?->name(),
            'converted_type' => $this->convertedType?->name,
            'repetition' => $this->repetition?->name,
            'max_definitions_level' => $this->maxDefinitionsLevel(),
            'max_repetitions_level' => $this->maxRepetitionsLevel(),
        ];
    }

    /**
     * @return array<Column>
     */
    public function children(): array
    {
        return $this->children;
    }

    /**
     * @return array<string, FlatColumn>
     */
    public function childrenFlat(): array
    {
        $flat = [];

        foreach ($this->children as $child) {
            if ($child instanceof self) {
                $flat = array_merge($flat, $child->childrenFlat());
            } else {
                /** @var FlatColumn $child */
                $flat[$child->flatPath()] = $child;
            }
        }

        return $flat;
    }

    public function convertedType(): ?ConvertedType
    {
        return $this->convertedType;
    }

    public function ddl(): array
    {
        $ddlArray = [
            'type' => 'group',
            'optional' => $this->repetition()?->value === Repetition::OPTIONAL->value,
            'children' => [],
        ];

        foreach ($this->children as $column) {
            $ddlArray['children'][$column->name()] = $column->ddl();
        }

        return $ddlArray;
    }

    public function flatPath(): string
    {
        if ($this->flatPath !== null) {
            return $this->flatPath;
        }

        $parent = $this->parent();

        if ($parent?->schemaRoot) {
            $this->flatPath = $this->name;

            return $this->flatPath;
        }

        $path = [$this->name];

        while ($parent) {
            $path[] = $parent->name();
            $parent = $parent->parent();

            if ($parent && $parent->schemaRoot) {
                break;
            }
        }

        $path = array_reverse($path);
        $this->flatPath = implode('.', $path);

        return $this->flatPath;
    }

    public function getListElement(): Column
    {
        if (!$this->isList()) {
            throw new InvalidArgumentException('Column ' . $this->flatPath() . ' is not a list');
        }

        if ($this->cachedListElement !== null) {
            return $this->cachedListElement;
        }

        if (!$this->isListAnnotated()) {
            return $this->cachedListElement = $this;
        }

        $repeated = $this->children[0] ?? null;

        if ($repeated === null) {
            throw new InvalidArgumentException(
                'Malformed list column ' . $this->flatPath() . ': missing repeated child',
            );
        }

        if (!$repeated instanceof self || $this->isTwoLevelListElement($repeated)) {
            return $this->cachedListElement = $repeated;
        }

        $element = $repeated->children[0] ?? null;

        if ($element === null) {
            throw new InvalidArgumentException(
                'Malformed list column ' . $this->flatPath() . ': missing element column',
            );
        }

        return $this->cachedListElement = $element;
    }

    public function getMapKeyColumn(): FlatColumn
    {
        if (!$this->isMap()) {
            throw new InvalidArgumentException('Column ' . $this->flatPath() . ' is not a map');
        }

        if ($this->cachedMapKeyColumn !== null) {
            return $this->cachedMapKeyColumn;
        }

        $wrapper = $this->children[0] ?? null;

        if (!$wrapper instanceof self) {
            throw new InvalidArgumentException(
                'Malformed map column ' . $this->flatPath() . ': missing key_value wrapper',
            );
        }

        $key = $wrapper->children[0] ?? null;

        if (!$key instanceof FlatColumn) {
            throw new InvalidArgumentException(
                'Malformed map column ' . $this->flatPath() . ': key column must be a flat column',
            );
        }

        return $this->cachedMapKeyColumn = $key;
    }

    public function getMapValueColumn(): ?Column
    {
        if (!$this->isMap()) {
            throw new InvalidArgumentException('Column ' . $this->flatPath() . ' is not a map');
        }

        if ($this->cachedMapValueColumn !== null) {
            return $this->cachedMapValueColumn;
        }

        $wrapper = $this->children[0] ?? null;

        if (!$wrapper instanceof self) {
            throw new InvalidArgumentException(
                'Malformed map column ' . $this->flatPath() . ': missing key_value wrapper',
            );
        }

        return $this->cachedMapValueColumn = $wrapper->children[1] ?? null;
    }

    public function isList(): bool
    {
        if ($this->cachedIsList !== null) {
            return $this->cachedIsList;
        }

        if ($this->parent?->isList() === true) {
            return $this->cachedIsList = false;
        }

        return $this->cachedIsList =
            $this->isListAnnotated()
            || ($this->repetition === Repetition::REPEATED && !$this->isMap() && $this->parent?->isMap() !== true);
    }

    public function isMap(): bool
    {
        return $this->cachedIsMap ??=
            $this->logicalType()?->name() === 'MAP' || $this->convertedType() === ConvertedType::MAP;
    }

    public function isMapElement(): bool
    {
        if ($this->parent === null) {
            return false;
        }

        if (
            $this->parent()?->logicalType()?->name() === 'MAP'
            || $this->parent()?->convertedType() === ConvertedType::MAP
        ) {
            return true;
        }

        if (
            $this->parent()?->parent()?->logicalType()?->name() === 'MAP'
            || $this->parent()?->parent()?->convertedType() === ConvertedType::MAP
        ) {
            return true;
        }

        return false;
    }

    public function isStruct(): bool
    {
        if ($this->isMap()) {
            return false;
        }

        if ($this->isList()) {
            return false;
        }

        return true;
    }

    public function logicalType(): ?LogicalType
    {
        return $this->logicalType;
    }

    public function makeRequired(): self
    {
        $this->repetition = Repetition::REQUIRED;

        return $this;
    }

    public function maxDefinitionsLevel(): int
    {
        if ($this->maxDefinitionsLevel !== null) {
            return $this->maxDefinitionsLevel;
        }

        if ($this->repetition === null) {
            $level = 0;
        } else {
            $level = $this->repetition === Repetition::REQUIRED ? 0 : 1;
        }

        return $this->maxDefinitionsLevel = $this->parent ? $level + $this->parent->maxDefinitionsLevel() : $level;
    }

    public function maxRepetitionsLevel(): int
    {
        if ($this->maxRepetitionsLevel !== null) {
            return $this->maxRepetitionsLevel;
        }

        if ($this->repetition === null) {
            $level = 0;
        } else {
            $level = $this->repetition() === Repetition::REPEATED ? 1 : 0;
        }

        return $this->maxRepetitionsLevel = $this->parent ? $level + $this->parent->maxRepetitionsLevel() : $level;
    }

    public function name(): string
    {
        return $this->name;
    }

    public function parent(): ?self
    {
        return $this->parent;
    }

    public function path(): array
    {
        return explode('.', $this->flatPath());
    }

    public function repetition(): ?Repetition
    {
        return $this->repetition;
    }

    public function repetitions(): Repetitions
    {
        if ($this->repetitions !== null) {
            return $this->repetitions;
        }

        $repetitions = [$this->repetition];

        $parent = $this->parent();

        while ($parent) {
            // Skip schema root
            if ($parent->parent() === null) {
                break;
            }

            $repetitions[] = $parent->repetition();
            $parent = $parent->parent();
        }

        $this->repetitions = new Repetitions(...array_reverse(array_values(array_filter($repetitions))));

        return $this->repetitions;
    }

    public function setParent(self $parent): void
    {
        $this->flatPath = null;
        $this->maxDefinitionsLevel = null;
        $this->maxRepetitionsLevel = null;
        $this->parent = $parent;

        foreach ($this->children as $child) {
            $child->setParent($this);
        }
    }

    /**
     * @return array<SchemaElement>
     */
    public function toThrift(): array
    {
        $elements = [
            new SchemaElement([
                'name' => $this->name(),
                'num_children' => count($this->children),
                'converted_type' => $this->convertedType?->value,
                'repetition_type' => $this->repetition()?->value,
                'logicalType' => $this->logicalType()?->toThrift(),
            ]),
        ];

        foreach ($this->children as $child) {
            if ($child instanceof FlatColumn) {
                $elements[] = $child->toThrift();
            }

            if ($child instanceof self) {
                $elements = array_merge($elements, $child->toThrift());
            }
        }

        return $elements;
    }

    public function type(): ?PhysicalType
    {
        return null;
    }

    public function typeLength(): ?int
    {
        return null;
    }

    private function isListAnnotated(): bool
    {
        return $this->logicalType()?->name() === 'LIST' || $this->convertedType() === ConvertedType::LIST;
    }

    private function isTwoLevelListElement(self $repeated): bool
    {
        if (count($repeated->children) !== 1) {
            return true;
        }

        return (
            !$repeated->isListAnnotated()
            && $repeated->children[0]->repetition() !== Repetition::REPEATED
            && ($repeated->name === 'array' || $repeated->name === $this->name . '_tuple')
        );
    }
}
