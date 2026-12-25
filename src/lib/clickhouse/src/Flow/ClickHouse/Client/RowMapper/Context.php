<?php

declare(strict_types=1);

namespace Flow\ClickHouse\Client\RowMapper;

use Flow\ClickHouse\Client\Client;
use Flow\ClickHouse\Client\Transport;
use Flow\ClickHouse\Exception\TypeMappingException;
use Flow\ClickHouse\Schema\Catalog;
use Flow\ClickHouse\Schema\TypesMap;
use Flow\Types\Exception\InvalidTypeException;
use Flow\Types\Type;
use Flow\Types\Type\Logical\StructureType;
use InvalidArgumentException;

use function array_key_exists;
use function Flow\Types\DSL\type_structure;
use function sprintf;

/**
 * @import-type Parameter from Transport
 */
final class Context
{
    /** @var null|StructureType<array<array-key, mixed>> */
    private ?StructureType $rowType = null;

    /**
     * @param array<string, Parameter> $parameters
     * @param list<array{name: string, type: string}> $columns
     * @param array<string, mixed> $data own data of the client
     */
    public function __construct(
        private readonly Client $client,
        private readonly string $query,
        private readonly array $parameters,
        private readonly array $columns,
        private readonly TypesMap $typesMap,
        private readonly array $data = [],
        private readonly ?Catalog $catalog = null,
    ) {}

    /**
     * @return array<string, mixed>
     */
    public function all(): array
    {
        return $this->data;
    }

    public function catalog(): ?Catalog
    {
        return $this->catalog;
    }

    public function client(): Client
    {
        return $this->client;
    }

    /**
     * @return list<array{name: string, type: string}>
     */
    public function columns(): array
    {
        return $this->columns;
    }

    /**
     * @template T
     *
     * @param Type<T> $type
     *
     * @throws InvalidArgumentException when the key is missing
     * @throws InvalidTypeException when the value does not have the type
     *
     * @return T
     */
    public function get(string $key, Type $type): mixed
    {
        if (!array_key_exists($key, $this->data)) {
            throw new InvalidArgumentException(sprintf('Context has no value for key "%s".', $key));
        }

        return $type->assert($this->data[$key]);
    }

    public function has(string $key): bool
    {
        return array_key_exists($key, $this->data);
    }

    /**
     * @return array<string, Parameter>
     */
    public function parameters(): array
    {
        return $this->parameters;
    }

    public function query(): string
    {
        return $this->query;
    }

    /**
     * @throws TypeMappingException
     *
     * @return StructureType<array<array-key, mixed>>
     */
    public function rowType(): StructureType
    {
        if ($this->rowType !== null) {
            return $this->rowType;
        }

        $types = [];

        foreach ($this->columns as $column) {
            try {
                $types[$column['name']] = $this->typesMap->toFlowType($column['type']);
            } catch (TypeMappingException $e) {
                throw TypeMappingException::column($column['name'], $e);
            }
        }

        return $this->rowType = type_structure($types);
    }
}
