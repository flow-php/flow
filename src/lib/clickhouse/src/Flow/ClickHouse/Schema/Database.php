<?php

declare(strict_types=1);

namespace Flow\ClickHouse\Schema;

use Flow\ClickHouse\Exception\SchemaException;
use Flow\ClickHouse\Sql\Identifier;
use InvalidArgumentException;

use function array_column;
use function array_key_exists;
use function array_map;
use function array_replace;
use function array_values;
use function in_array;
use function sprintf;
use function strlen;
use function substr;

/**
 * @import-type TableShape from Table
 * @import-type ViewShape from View
 * @import-type MaterializedViewShape from MaterializedView
 *
 * @type DatabaseShape = array{name: string, tables?: list<TableShape>, views?: list<ViewShape>, materialized_views?: list<MaterializedViewShape>}
 */
final readonly class Database
{
    /**
     * @var list<MaterializedView>
     */
    public array $materializedViews;

    /**
     * @var list<Table>
     */
    public array $tables;

    /**
     * @var list<View>
     */
    public array $views;

    /**
     * @param list<Table> $tables
     * @param list<View> $views
     * @param list<MaterializedView> $materializedViews
     *
     * @throws InvalidArgumentException
     */
    public function __construct(
        public string $name,
        array $tables = [],
        array $views = [],
        array $materializedViews = [],
    ) {
        Identifier::name($name);

        $names = [];

        foreach ([...$tables, ...$views, ...$materializedViews] as $object) {
            if ($object->database !== null && $object->database !== $name) {
                throw new InvalidArgumentException(sprintf(
                    '"%1$s" names the database "%2$s", but it is in the list of the database "%3$s". Remove the database from "%1$s", or move it to the other list.',
                    $object->name,
                    $object->database,
                    $name,
                ));
            }

            if (array_key_exists($object->name, $names)) {
                throw new InvalidArgumentException(sprintf(
                    'Database "%s" has two objects named "%s". Tables and views share their names in ClickHouse. Rename one of them.',
                    $name,
                    $object->name,
                ));
            }

            $names[$object->name] = true;
        }

        $this->tables = array_map(
            static fn(Table $table): Table => new Table($table->name, $table->columns, $table->options, $name),
            $tables,
        );
        $this->views = array_map(
            static fn(View $view): View => new View($view->name, $view->definition, $name),
            $views,
        );
        $this->materializedViews = array_map(
            static fn(MaterializedView $view): MaterializedView => new MaterializedView(
                $view->name,
                $view->targetTable,
                $view->definition,
                $name,
            ),
            $materializedViews,
        );
    }

    /**
     * @param DatabaseShape $data
     *
     * @throws InvalidArgumentException
     */
    public static function fromArray(array $data): self
    {
        return new self(
            $data['name'],
            array_map(Table::fromArray(...), $data['tables'] ?? []),
            array_map(View::fromArray(...), $data['views'] ?? []),
            array_map(MaterializedView::fromArray(...), $data['materialized_views'] ?? []),
        );
    }

    public function hasTable(string $name): bool
    {
        return in_array($name, $this->tableNames(), true);
    }

    /**
     * @throws InvalidArgumentException
     */
    public function merge(self $other): self
    {
        return new self(
            $this->name,
            array_values(array_replace(
                array_column($this->tables, null, 'name'),
                array_column($other->tables, null, 'name'),
            )),
            array_values(array_replace(
                array_column($this->views, null, 'name'),
                array_column($other->views, null, 'name'),
            )),
            array_values(array_replace(
                array_column($this->materializedViews, null, 'name'),
                array_column($other->materializedViews, null, 'name'),
            )),
        );
    }

    /**
     * @return DatabaseShape
     */
    public function normalize(): array
    {
        return [
            'name' => $this->name,
            'tables' => array_map(static fn(Table $table): array => $table->normalize(), $this->tables),
            'views' => array_map(static fn(View $view): array => $view->normalize(), $this->views),
            'materialized_views' => array_map(
                static fn(MaterializedView $view): array => $view->normalize(),
                $this->materializedViews,
            ),
        ];
    }

    /**
     * @throws SchemaException
     */
    public function table(string $name): Table
    {
        foreach ($this->tables as $table) {
            if ($table->name === $name) {
                return $table;
            }
        }

        throw SchemaException::tableNotInCatalog($this->name, $name, $this->tableNames());
    }

    /**
     * @return list<string>
     */
    public function tableNames(): array
    {
        return array_map(static fn(Table $table): string => $table->name, $this->tables);
    }

    /**
     * @throws InvalidArgumentException
     */
    public function toDropSql(): string
    {
        return 'DROP DATABASE ' . Identifier::name($this->name);
    }

    /**
     * @throws InvalidArgumentException
     */
    public function toDropSqlIfExists(): string
    {
        return 'DROP DATABASE IF EXISTS' . substr($this->toDropSql(), strlen('DROP DATABASE'));
    }

    /**
     * @throws InvalidArgumentException
     */
    public function toSql(): string
    {
        return 'CREATE DATABASE ' . Identifier::name($this->name);
    }

    /**
     * @throws InvalidArgumentException
     */
    public function toSqlIfNotExists(): string
    {
        return 'CREATE DATABASE IF NOT EXISTS' . substr($this->toSql(), strlen('CREATE DATABASE'));
    }
}
