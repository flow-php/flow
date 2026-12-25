<?php

declare(strict_types=1);

namespace Flow\ClickHouse\Schema;

use Flow\ClickHouse\Sql\Identifier;
use InvalidArgumentException;

use function sprintf;
use function str_contains;
use function strlen;
use function substr;

/**
 * @type MaterializedViewShape = array{name: string, target_table: string, definition: string, database?: ?string}
 */
final readonly class MaterializedView
{
    /**
     * @param string $targetTable "table" or "database.table"
     *
     * @throws InvalidArgumentException
     */
    public function __construct(
        public string $name,
        public string $targetTable,
        public string $definition,
        public ?string $database = null,
    ) {
        Identifier::name($name);
        Identifier::table($targetTable);

        if ($database !== null) {
            Identifier::name($database);
        }
    }

    /**
     * @param MaterializedViewShape $data
     *
     * @throws InvalidArgumentException
     */
    public static function fromArray(array $data): self
    {
        return new self($data['name'], $data['target_table'], $data['definition'], $data['database'] ?? null);
    }

    /**
     * @return MaterializedViewShape
     */
    public function normalize(): array
    {
        return [
            'name' => $this->name,
            'target_table' => $this->targetTable,
            'definition' => $this->definition,
            'database' => $this->database,
        ];
    }

    /**
     * @throws InvalidArgumentException
     */
    public function toDropSql(): string
    {
        return sprintf(
            'DROP VIEW %s%s',
            $this->database === null ? '' : Identifier::name($this->database) . '.',
            Identifier::name($this->name),
        );
    }

    /**
     * @throws InvalidArgumentException
     */
    public function toDropSqlIfExists(): string
    {
        return 'DROP VIEW IF EXISTS' . substr($this->toDropSql(), strlen('DROP VIEW'));
    }

    /**
     * @throws InvalidArgumentException
     */
    public function toSql(): string
    {
        $database = $this->database === null ? '' : Identifier::name($this->database) . '.';

        return sprintf(
            'CREATE MATERIALIZED VIEW %s%s TO %s%s AS %s',
            $database,
            Identifier::name($this->name),
            str_contains($this->targetTable, '.') ? '' : $database,
            Identifier::table($this->targetTable),
            $this->definition,
        );
    }
}
