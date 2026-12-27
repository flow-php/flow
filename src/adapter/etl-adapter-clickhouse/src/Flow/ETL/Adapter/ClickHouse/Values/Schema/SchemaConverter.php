<?php

declare(strict_types=1);

namespace Flow\ETL\Adapter\ClickHouse\Values\Schema;

use Flow\ClickHouse\Exception\TypeMappingException;
use Flow\ClickHouse\Schema\Column;
use Flow\ClickHouse\Schema\DefaultKind;
use Flow\ClickHouse\Schema\Table;
use Flow\ClickHouse\Schema\TableOptions;
use Flow\ClickHouse\Schema\TypesMap;
use Flow\ClickHouse\Sql\Identifier;
use Flow\ClickHouse\Sql\InputColumn;
use Flow\ETL\Foundation\Exception\InvalidArgumentException;
use Flow\ETL\Foundation\Exception\RuntimeException;
use Flow\ETL\Values\Schema;
use Flow\ETL\Values\Schema\Definition;
use Flow\ETL\Values\Schema\Definitions;
use Flow\ETL\Values\Schema\Metadata;
use Flow\Types\Type;
use Flow\Types\Type\Logical\NumericStringType;
use Flow\Types\Type\Logical\OptionalType;
use InvalidArgumentException as SqlInvalidArgumentException;

use function array_column;
use function array_filter;
use function array_map;
use function array_search;
use function array_slice;
use function array_values;
use function count;
use function Flow\Types\DSL\type_integer;
use function Flow\Types\DSL\type_optional;
use function Flow\Types\DSL\type_string;
use function implode;
use function ksort;
use function preg_match;
use function usort;

final readonly class SchemaConverter
{
    public function __construct(
        private TypesMap $typesMap = new TypesMap(),
    ) {}

    /**
     * @throws InvalidArgumentException
     * @throws RuntimeException
     * @throws TypeMappingException
     */
    public function toClickHouseTable(
        Schema $schema,
        string $tableName,
        ?string $database = null,
        ?TableOptions $options = null,
    ): Table {
        $definitions = $schema->definitions();

        if ($definitions === []) {
            throw new RuntimeException(
                'Cannot convert an empty Flow schema to a ClickHouse table: at least one column is required.',
            );
        }

        $options = $this->withKeys($options ?? new TableOptions(), $schema, $tableName);
        $keys = [...$options->orderBy, ...$options->primaryKey];
        $columns = [];

        foreach ($definitions as $definition) {
            $columns[] = $this->toColumn(
                $definition,
                $this->positionInKey($definition->name(), $keys) === null
                    ? $this->toClickHouseType($definition)
                    : $this->toClickHouseKeyType($definition),
            );
        }

        return new Table($tableName, $columns, $options, $database);
    }

    /**
     * A key column is never Nullable, unless ClickHouseMetadata::type() says so.
     *
     * @param Definition<mixed> $definition
     *
     * @throws InvalidArgumentException
     * @throws TypeMappingException
     */
    public function toClickHouseKeyType(Definition $definition): string
    {
        return (
            $this->explicitType($definition)
            ?? $this->decimalType($definition)
            ?? $this->mappedType($definition, $definition->type())
        );
    }

    /**
     * @param Definition<mixed> $definition
     *
     * @throws InvalidArgumentException
     * @throws TypeMappingException
     */
    public function toClickHouseType(Definition $definition): string
    {
        if (!$definition->isNullable()) {
            return $this->toClickHouseKeyType($definition);
        }

        $explicit = $this->explicitType($definition);

        if ($explicit !== null) {
            $nullable = $this->nullableForm($definition, $explicit);

            return $nullable === $explicit
                ? $explicit
                : throw InvalidArgumentException::because(
                    'Column "%s" is nullable, but its ClickHouse type "%s" is not. Write %s.',
                    $definition->name(),
                    $explicit,
                    $nullable,
                );
        }

        $decimal = $this->decimalType($definition);

        return $decimal === null
            ? $this->mappedType($definition, type_optional($definition->type()))
            : $this->nullableForm($definition, $decimal);
    }

    /**
     * @throws TypeMappingException
     *
     * @return Definition<mixed>
     */
    public function toFlowDefinition(Column $column): Definition
    {
        return $this->toDefinition($column, [], null, null);
    }

    /**
     * @throws TypeMappingException
     */
    public function toFlowSchema(Table $table): Schema
    {
        $keys = [...$table->options->orderBy, ...$table->options->primaryKey];
        $orderBy = $this->plainColumns($table->options->orderBy, $table->columnNames());
        $primaryKey = $this->plainColumns($table->options->primaryKey, $table->columnNames());

        return new Schema(...array_map(fn(Column $column): Definition => $this->toDefinition(
            $column,
            $keys,
            $orderBy,
            $primaryKey,
        ), $table->columns));
    }

    /**
     * @param Definition<mixed> $definition
     *
     * @throws InvalidArgumentException
     *
     * @return null|string null without a precision and a scale in the metadata
     */
    private function decimalType(Definition $definition): ?string
    {
        $precision = $definition->metadata()->getAs(ClickHouseMetadata::PRECISION->value, type_integer());
        $scale = $definition->metadata()->getAs(ClickHouseMetadata::SCALE->value, type_integer());

        if ($precision === null && $scale === null) {
            return null;
        }

        $type = $definition->type();

        if (!$type instanceof NumericStringType) {
            throw InvalidArgumentException::because(
                'Column "%s" has a precision or a scale, but its Flow type is "%s". Only a numeric string becomes a Decimal.',
                $definition->name(),
                $type->toString(),
            );
        }

        if ($precision === null) {
            throw InvalidArgumentException::because(
                'Column "%s" has a scale and no precision. Add ClickHouseMetadata::precision().',
                $definition->name(),
            );
        }

        return 'Decimal(' . $precision . ', ' . ($scale ?? 0) . ')';
    }

    private function defaultKindMetadata(DefaultKind $kind): ClickHouseMetadata
    {
        return match ($kind) {
            DefaultKind::ALIAS => ClickHouseMetadata::ALIAS,
            DefaultKind::DEFAULT => ClickHouseMetadata::DEFAULT,
            DefaultKind::EPHEMERAL => ClickHouseMetadata::EPHEMERAL,
            DefaultKind::MATERIALIZED => ClickHouseMetadata::MATERIALIZED,
        };
    }

    /**
     * @param Definition<mixed> $definition
     *
     * @throws InvalidArgumentException
     *
     * @return null|string null without a type in the metadata
     */
    private function explicitType(Definition $definition): ?string
    {
        $type = $definition->metadata()->getAs(ClickHouseMetadata::TYPE->value, type_string());

        if ($type !== null && !$definition->isNullable() && InputColumn::isNullable($type)) {
            throw InvalidArgumentException::because(
                'Column "%s" is not nullable, but its ClickHouse type "%s" is. Write the type without Nullable, or make the column nullable.',
                $definition->name(),
                $type,
            );
        }

        return $type;
    }

    /**
     * @param Definition<mixed> $definition
     * @param Type<mixed> $type
     *
     * @throws TypeMappingException
     */
    private function mappedType(Definition $definition, Type $type): string
    {
        try {
            return $this->typesMap->toClickHouseType($type);
        } catch (TypeMappingException $e) {
            throw TypeMappingException::column($definition->name(), $e);
        }
    }

    /**
     * @param Definition<mixed> $definition
     *
     * @throws InvalidArgumentException
     */
    private function nullableForm(Definition $definition, string $type): string
    {
        try {
            return InputColumn::nullableForm($type);
        } catch (SqlInvalidArgumentException $e) {
            throw InvalidArgumentException::because(
                'Column "%s" is nullable. %s',
                $definition->name(),
                $e->getMessage(),
            );
        }
    }

    /**
     * @return list<string>
     */
    private function keyOfMetadata(Schema $schema, ClickHouseMetadata $key): array
    {
        $columns = [];

        foreach ($schema->definitions() as $definition) {
            $position = $definition->metadata()->getAs($key->value, type_integer());

            if ($position !== null) {
                $columns[] = ['name' => $definition->name(), 'position' => $position];
            }
        }

        usort($columns, static fn(array $a, array $b): int => $a['position'] <=> $b['position']);

        return array_column($columns, 'name');
    }

    /**
     * @param list<string> $key
     */
    private function positionInKey(string $column, array $key): ?int
    {
        $position = array_search(Identifier::inExpression($column), $key, true);
        $position = $position === false ? array_search(Identifier::name($column), $key, true) : $position;

        return $position === false ? null : $position;
    }

    /**
     * @param Definition<mixed> $definition
     *
     * @throws InvalidArgumentException
     */
    private function toColumn(Definition $definition, string $type): Column
    {
        $metadata = $definition->metadata();
        $kinds = array_filter(DefaultKind::cases(), fn(
            DefaultKind $kind,
        ): bool => $metadata->has($this->defaultKindMetadata($kind)->value));

        if (count($kinds) > 1) {
            throw InvalidArgumentException::because(
                'Column "%s" has more than one default kind: %s. ClickHouse allows one.',
                $definition->name(),
                implode(', ', array_column($kinds, 'value')),
            );
        }

        $kind = array_values($kinds)[0] ?? null;
        $expression = $kind === null ? null : $metadata->get($this->defaultKindMetadata($kind)->value);

        return new Column(
            name: $definition->name(),
            type: $type,
            defaultKind: $kind,
            defaultExpression: $expression === null || $expression === true ? null : type_string()->cast($expression),
            comment: $metadata->getAs(ClickHouseMetadata::COMMENT->value, type_string()),
            codec: $metadata->getAs(ClickHouseMetadata::CODEC->value, type_string()),
            ttl: $metadata->getAs(ClickHouseMetadata::TTL->value, type_string()),
        );
    }

    /**
     * @param list<string> $keys the parts of both keys, columns and expressions
     * @param null|list<string> $orderBy
     * @param null|list<string> $primaryKey
     *
     * @throws TypeMappingException
     *
     * @return Definition<mixed>
     */
    private function toDefinition(Column $column, array $keys, ?array $orderBy, ?array $primaryKey): Definition
    {
        try {
            $type = $this->typesMap->toFlowType($column->type);
        } catch (TypeMappingException $e) {
            throw TypeMappingException::column($column->name, $e);
        }

        $definition = Definitions::of(
            $column->name,
            $type,
            metadata: $this->toMetadata($column, $orderBy, $primaryKey),
        );
        $matches = [];

        if (
            ($type instanceof OptionalType ? $type->base() : $type) instanceof NumericStringType
            && preg_match('/^(?:Nullable\()?Decimal\((\d+), (\d+)\)\)?$/D', $column->type, $matches) === 1
        ) {
            $definition = $definition->setMetadata(
                $definition
                    ->metadata()
                    ->merge(ClickHouseMetadata::precision((int) $matches[1]))
                    ->merge(ClickHouseMetadata::scale((int) $matches[2])),
            );
        }

        try {
            $clickHouseType = $this->positionInKey($column->name, $keys) === null
                ? $this->toClickHouseType($definition)
                : $this->toClickHouseKeyType($definition);
        } catch (TypeMappingException) {
            $clickHouseType = null;
        }

        return $clickHouseType === $column->type
            ? $definition
            : $definition->setMetadata($definition->metadata()->merge(ClickHouseMetadata::type($column->type)));
    }

    /**
     * @param null|list<string> $orderBy
     * @param null|list<string> $primaryKey
     */
    private function toMetadata(Column $column, ?array $orderBy, ?array $primaryKey): Metadata
    {
        $metadata = Metadata::empty();

        if ($column->defaultKind !== null) {
            $metadata = $metadata->add(
                $this->defaultKindMetadata($column->defaultKind)->value,
                $column->defaultExpression ?? true,
            );
        }

        if ($column->codec !== null) {
            $metadata = $metadata->merge(ClickHouseMetadata::codec($column->codec));
        }

        if ($column->comment !== null) {
            $metadata = $metadata->merge(ClickHouseMetadata::comment($column->comment));
        }

        if ($column->ttl !== null) {
            $metadata = $metadata->merge(ClickHouseMetadata::ttl($column->ttl));
        }

        if ($orderBy === null || $primaryKey === null) {
            return $metadata;
        }

        $position = array_search($column->name, $orderBy, true);

        if ($position !== false) {
            $metadata = $metadata->merge(ClickHouseMetadata::sortingKey($position));
        }

        $position = array_search($column->name, $primaryKey, true);

        return $position === false ? $metadata : $metadata->merge(ClickHouseMetadata::primaryKey($position));
    }

    /**
     * @param list<string> $key
     * @param list<string> $columns
     *
     * @return null|list<string> null when a part of the key is an expression
     */
    private function plainColumns(array $key, array $columns): ?array
    {
        $names = [];

        foreach ($columns as $column) {
            $position = $this->positionInKey($column, $key);

            if ($position !== null) {
                $names[$position] = $column;
            }
        }

        ksort($names);

        return count($names) === count($key) ? array_values($names) : null;
    }

    /**
     * @throws InvalidArgumentException
     */
    private function withKeys(TableOptions $options, Schema $schema, string $tableName): TableOptions
    {
        $orderBy = $this->keyOfMetadata($schema, ClickHouseMetadata::SORTING_KEY);
        $primaryKey = $this->keyOfMetadata($schema, ClickHouseMetadata::PRIMARY_KEY);

        if ($orderBy === [] && $primaryKey === []) {
            return $options;
        }

        $columns = array_values(array_map(
            static fn(Definition $definition): string => $definition->name(),
            $schema->definitions(),
        ));
        $merged = [];

        foreach ([
            'sorting' => [$orderBy, $options->orderBy],
            'primary' => [$primaryKey, $options->primaryKey],
        ] as $name => [$inMetadata, $inOptions]) {
            if ($inMetadata !== [] && $inOptions !== [] && $this->plainColumns($inOptions, $columns) !== $inMetadata) {
                throw InvalidArgumentException::because(
                    'Table "%s" has the %s key (%s) in the metadata and (%s) in the options. Give it in one place, or the same in both.',
                    $tableName,
                    $name,
                    implode(', ', $inMetadata),
                    implode(', ', $inOptions),
                );
            }

            $merged[$name] = $inOptions === [] ? array_map(Identifier::inExpression(...), $inMetadata) : $inOptions;
        }

        $prefix = array_slice($merged['sorting'], 0, count($merged['primary']));

        if (
            $merged['sorting'] !== []
            && ($this->plainColumns($prefix, $columns) ?? $prefix)
                !== ($this->plainColumns($merged['primary'], $columns) ?? $merged['primary'])
        ) {
            throw InvalidArgumentException::because(
                'Table "%s" has the primary key (%s), which is no prefix of its sorting key (%s). Start the sorting key with the primary key.',
                $tableName,
                implode(', ', $merged['primary']),
                implode(', ', $merged['sorting']),
            );
        }

        return TableOptions::fromArray([
            ...$options->normalize(),
            'order_by' => $merged['sorting'],
            'primary_key' => $merged['primary'],
        ]);
    }
}
