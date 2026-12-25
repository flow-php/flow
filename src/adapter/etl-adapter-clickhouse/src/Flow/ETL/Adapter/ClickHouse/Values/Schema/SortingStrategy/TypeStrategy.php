<?php

declare(strict_types=1);

namespace Flow\ETL\Adapter\ClickHouse\Values\Schema\SortingStrategy;

use Flow\ClickHouse\Exception\TypeMappingException;
use Flow\ClickHouse\Schema\TypesMap;
use Flow\ETL\Adapter\ClickHouse\Values\Schema\ClickHouseMetadata;
use Flow\ETL\Adapter\ClickHouse\Values\Schema\SchemaConverter;
use Flow\ETL\Foundation\Exception\InvalidArgumentException;
use Flow\ETL\Values\Schema\Definition;
use Flow\ETL\Values\Schema\SortingStrategy;

use function Flow\Types\DSL\type_integer;

final readonly class TypeStrategy implements SortingStrategy
{
    private SchemaConverter $converter;

    public function __construct(TypesMap $typesMap = new TypesMap())
    {
        $this->converter = new SchemaConverter($typesMap);
    }

    /**
     * @param Definition<mixed> $left
     * @param Definition<mixed> $right
     *
     * @throws InvalidArgumentException
     */
    public function compare(Definition $left, Definition $right): int
    {
        $leftPosition = $this->keyPosition($left);
        $rightPosition = $this->keyPosition($right);

        if ($leftPosition !== null && $rightPosition !== null) {
            return $leftPosition <=> $rightPosition;
        }

        if ($leftPosition !== null || $rightPosition !== null) {
            return $leftPosition !== null ? -1 : 1;
        }

        return [$this->clickHouseType($left), $left->name()] <=> [$this->clickHouseType($right), $right->name()];
    }

    /**
     * @param Definition<mixed> $definition
     *
     * @throws InvalidArgumentException
     */
    private function clickHouseType(Definition $definition): string
    {
        try {
            return $this->converter->toClickHouseType($definition);
        } catch (TypeMappingException) {
            return "\xff" . $definition->type()->toString();
        }
    }

    /**
     * @param Definition<mixed> $definition
     */
    private function keyPosition(Definition $definition): ?int
    {
        return (
            $definition->metadata()->getAs(
                ClickHouseMetadata::SORTING_KEY->value,
                type_integer(),
            ) ?? $definition->metadata()->getAs(ClickHouseMetadata::PRIMARY_KEY->value, type_integer())
        );
    }
}
