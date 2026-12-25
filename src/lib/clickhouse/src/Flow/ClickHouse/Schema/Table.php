<?php

declare(strict_types=1);

namespace Flow\ClickHouse\Schema;

use Flow\ClickHouse\Sql\Identifier;
use Flow\ClickHouse\Sql\StringLiteral;
use InvalidArgumentException;

use function array_key_exists;
use function array_map;
use function count;
use function implode;
use function sprintf;
use function strlen;
use function substr;

/**
 * @import-type ColumnShape from Column
 * @import-type TableOptionsShape from TableOptions
 *
 * @type TableShape = array{name: string, columns: list<ColumnShape>, options?: TableOptionsShape, database?: ?string}
 */
final readonly class Table
{
    /**
     * @param list<Column> $columns
     *
     * @throws InvalidArgumentException
     */
    public function __construct(
        public string $name,
        public array $columns,
        public TableOptions $options = new TableOptions(),
        public ?string $database = null,
    ) {
        Identifier::name($name);

        if ($database !== null) {
            Identifier::name($database);
        }

        if ($columns === []) {
            throw new InvalidArgumentException(sprintf(
                'Table "%s" has no columns. A ClickHouse table needs at least one.',
                $this->fullName(),
            ));
        }

        $names = [];

        foreach ($columns as $column) {
            if (array_key_exists($column->name, $names)) {
                throw new InvalidArgumentException(sprintf(
                    'Table "%s" has two columns named "%s". Give each column its own name.',
                    $this->fullName(),
                    $column->name,
                ));
            }

            $names[$column->name] = true;
        }
    }

    /**
     * @param TableShape $data
     *
     * @throws InvalidArgumentException
     */
    public static function fromArray(array $data): self
    {
        return new self(
            name: $data['name'],
            columns: array_map(Column::fromArray(...), $data['columns']),
            options: TableOptions::fromArray($data['options'] ?? []),
            database: $data['database'] ?? null,
        );
    }

    /**
     * @throws InvalidArgumentException
     */
    public function column(string $name): Column
    {
        foreach ($this->columns as $column) {
            if ($column->name === $name) {
                return $column;
            }
        }

        throw Identifier::unknownColumn($this->fullName(), $name, $this->columnNames());
    }

    /**
     * @return list<string>
     */
    public function columnNames(): array
    {
        return array_map(static fn(Column $column): string => $column->name, $this->columns);
    }

    public function hasColumn(string $name): bool
    {
        foreach ($this->columns as $column) {
            if ($column->name === $name) {
                return true;
            }
        }

        return false;
    }

    public function isEqual(self $other): bool
    {
        if (
            $this->name !== $other->name
            || $this->database !== $other->database
            || count($this->columns) !== count($other->columns)
            || $this->options->normalize() !== $other->options->normalize()
        ) {
            return false;
        }

        foreach ($this->columns as $index => $column) {
            if (!$column->isEqual($other->columns[$index])) {
                return false;
            }
        }

        return true;
    }

    /**
     * @return TableShape
     */
    public function normalize(): array
    {
        return [
            'name' => $this->name,
            'columns' => array_map(static fn(Column $column): array => $column->normalize(), $this->columns),
            'options' => $this->options->normalize(),
            'database' => $this->database,
        ];
    }

    /**
     * @throws InvalidArgumentException
     */
    public function toDropSql(): string
    {
        return sprintf(
            'DROP TABLE %s%s',
            $this->database === null ? '' : Identifier::name($this->database) . '.',
            Identifier::name($this->name),
        );
    }

    /**
     * @throws InvalidArgumentException
     */
    public function toDropSqlIfExists(): string
    {
        return 'DROP TABLE IF EXISTS' . substr($this->toDropSql(), strlen('DROP TABLE'));
    }

    /**
     * @throws InvalidArgumentException
     */
    public function toSql(): string
    {
        $options = $this->options;
        $sql = sprintf(
            'CREATE TABLE %s%s (%s) ENGINE = %s',
            $this->database === null ? '' : Identifier::name($this->database) . '.',
            Identifier::name($this->name),
            implode(', ', [
                ...array_map(static fn(Column $column): string => $column->toSql(), $this->columns),
                ...array_map(static fn(string $index): string => 'INDEX ' . $index, $options->indexes),
                ...array_map(static fn(string $check): string => 'CONSTRAINT ' . $check, $options->checks),
                ...array_map(
                    static fn(string $projection): string => 'PROJECTION ' . $projection,
                    $options->projections,
                ),
            ]),
            $options->engine,
        );

        if ($options->partitionBy !== null) {
            $sql .= ' PARTITION BY (' . $options->partitionBy . ')';
        }

        if ($options->primaryKey !== []) {
            $sql .= ' PRIMARY KEY (' . implode(', ', $options->primaryKey) . ')';
        }

        if ($options->orderBy !== []) {
            $sql .= ' ORDER BY (' . implode(', ', $options->orderBy) . ')';
        } elseif ($options->primaryKey === [] && $options->isMergeTree()) {
            $sql .= ' ORDER BY tuple()';
        }

        if ($options->sampleBy !== null) {
            $sql .= ' SAMPLE BY ' . $options->sampleBy;
        }

        if ($options->ttl !== null) {
            $sql .= ' TTL ' . $options->ttl;
        }

        if ($options->settings !== []) {
            $settings = [];

            foreach ($options->settings as $name => $value) {
                $settings[] = $name . ' = ' . StringLiteral::ofSetting($value);
            }

            $sql .= ' SETTINGS ' . implode(', ', $settings);
        }

        if ($options->comment !== null) {
            $sql .= ' COMMENT ' . StringLiteral::of($options->comment);
        }

        return $sql;
    }

    /**
     * @throws InvalidArgumentException
     */
    public function toSqlIfNotExists(): string
    {
        return 'CREATE TABLE IF NOT EXISTS' . substr($this->toSql(), strlen('CREATE TABLE'));
    }

    /**
     * @throws InvalidArgumentException
     */
    public function withName(string $name): self
    {
        return new self($name, $this->columns, $this->options, $this->database);
    }

    private function fullName(): string
    {
        return $this->database === null ? $this->name : $this->database . '.' . $this->name;
    }
}
