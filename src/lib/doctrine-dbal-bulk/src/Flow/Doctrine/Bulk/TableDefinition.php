<?php

declare(strict_types=1);

namespace Flow\Doctrine\Bulk;

use Doctrine\DBAL\Connection;
use Doctrine\DBAL\Platforms\AbstractPlatform;
use Doctrine\DBAL\Schema\Column;
use Doctrine\DBAL\Schema\Name\OptionallyQualifiedName;
use Doctrine\DBAL\Schema\Name\Parsers;
use Doctrine\DBAL\Types\Type;
use Flow\Doctrine\Bulk\Exception\RuntimeException;

use function array_key_exists;
use function sprintf;

final class TableDefinition
{
    /**
     * @var null|array<string, Column>
     */
    private ?array $columns = null;

    private ?OptionallyQualifiedName $exactName = null;

    /**
     * @var array<string, Type>
     */
    private array $types = [];

    public function __construct(
        private readonly string $name,
        private readonly Connection $connection,
    ) {}

    /**
     * @throws RuntimeException
     */
    public function dbalColumn(string $columnName): Column
    {
        $columns = $this->getColumns();

        if (!array_key_exists($columnName, $columns)) {
            throw new RuntimeException("Column with name {$columnName}, not found in table: {$this->name}");
        }

        return $columns[$columnName];
    }

    public function dbalType(string $typeName): Type
    {
        return $this->types[$typeName] ??= $this->connection->getConfiguration()->getTypeProvider()->get($typeName);
    }

    /**
     * @param BulkData $bulkData
     *
     * @throws RuntimeException
     *
     * @return array<int<0, max>, string>|array<string, string>
     */
    public function dbalParameterTypes(BulkData $bulkData): array
    {
        return match ($bulkData->parametersStyle()) {
            SQLParametersStyle::NAMED => $this->dbalTypes($bulkData),
            SQLParametersStyle::POSITIONAL => $this->dbalPositionalTypes($bulkData),
        };
    }

    /**
     * @return array<int<0, max>, string>
     */
    public function dbalPositionalTypes(BulkData $bulkData): array
    {
        $types = [];

        for ($i = 0; $i < $bulkData->count(); $i++) {
            foreach ($bulkData->columns()->all() as $columnName) {
                $dbColumn = $this->dbalColumn($columnName);
                $types[] = $dbColumn->getTypeName();
            }
        }

        return $types;
    }

    /**
     * @param BulkData $bulkData
     *
     * @throws RuntimeException
     *
     * @return array<string, string>
     */
    public function dbalTypes(BulkData $bulkData): array
    {
        $types = [];

        foreach ($bulkData->columns()->all() as $columnName) {
            $dbColumn = $this->dbalColumn($columnName);

            for ($i = 0; $i < $bulkData->count(); $i++) {
                $types[$columnName . '_' . $i] = $dbColumn->getTypeName();
            }
        }

        return $types;
    }

    /**
     * @return string
     */
    public function name(): string
    {
        return $this->name;
    }

    /**
     * @throws RuntimeException
     */
    public function quotedName(): string
    {
        return $this->exactName()->toSQL($this->platform());
    }

    public function platform(): AbstractPlatform
    {
        return $this->connection->getDatabasePlatform();
    }

    /**
     * @return array<string, Column>
     */
    private function getColumns(): array
    {
        if ($this->columns !== null) {
            return $this->columns;
        }

        $columns = [];

        foreach ($this->connection->createSchemaManager()->introspectTableColumns($this->exactName()) as $column) {
            $columns[$column->getObjectName()->getIdentifier()->getValue()] = $column;
        }

        if ($columns === []) {
            throw new RuntimeException(sprintf(
                'Table "%s" not found, no table has the exact name %s.',
                $this->name,
                $this->quotedName(),
            ));
        }

        return $this->columns = $columns;
    }

    /**
     * @throws RuntimeException
     */
    private function exactName(): OptionallyQualifiedName
    {
        if ($this->exactName !== null) {
            return $this->exactName;
        }

        $parsed = Parsers::getOptionallyQualifiedNameParser()->parse($this->name);
        $qualifier = $parsed->getQualifier()?->getValue();

        if ($qualifier !== null && !$this->platform()->supportsSchemas()) {
            throw new RuntimeException(sprintf(
                'Table "%s" has the schema qualifier "%s", but this database platform does not support schemas. Pass the table name without "%s.".',
                $this->name,
                $qualifier,
                $qualifier,
            ));
        }

        return $this->exactName = OptionallyQualifiedName::quoted(
            $parsed->getUnqualifiedName()->getValue(),
            $qualifier,
        );
    }
}
