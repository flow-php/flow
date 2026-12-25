<?php

declare(strict_types=1);

namespace Flow\ClickHouse\Schema\Diff;

use Flow\ClickHouse\Client\Client;
use Flow\ClickHouse\Exception\QueryException;
use Flow\ClickHouse\Exception\SchemaException;
use Flow\ClickHouse\Schema\Catalog;
use Flow\ClickHouse\Schema\ClientCatalogProvider;
use Flow\ClickHouse\Schema\Database;
use Flow\ClickHouse\Schema\MaterializedView;
use Flow\ClickHouse\Schema\Table;
use Flow\ClickHouse\Schema\View;
use Flow\ClickHouse\Sql\Identifier;
use InvalidArgumentException;

use function array_column;
use function array_diff;
use function array_filter;
use function array_key_exists;
use function array_keys;
use function array_map;
use function array_merge;
use function array_values;
use function count;
use function Flow\Types\DSL\type_string;
use function in_array;
use function max;
use function sprintf;
use function str_contains;
use function strval;

final readonly class CatalogComparator
{
    // nearly every table has an id, and a wrong rename fills a new table with old rows
    private const float EQUAL_COLUMNS_OF_A_RENAME = 0.5;

    private RenameStrategy $renameStrategy;

    private ServerExpressions $server;

    public function __construct(
        private Client $client,
        ?RenameStrategy $renameStrategy = null,
    ) {
        $this->renameStrategy = $renameStrategy ?? new SimilarNameRenameStrategy();
        $this->server = new ServerExpressions($client);
    }

    /**
     * @param bool $dropIfExists true writes IF EXISTS into each DROP
     *
     * @throws InvalidArgumentException
     * @throws QueryException
     * @throws SchemaException when a difference has no safe statement
     */
    public function compare(Catalog $source, Catalog $target, bool $dropIfExists = false): CatalogDiff
    {
        self::refuseNames($source, $target);

        $functionsWritten = $this->functionsWritten($source, $target);
        $views = self::views($source);
        $changes = $this->viewChanges($views, self::views($target));
        $databaseEngines = null;
        $databasesAdded = [];
        $tables = [];

        foreach ($target->all() as $database) {
            if (!$source->has($database->name)) {
                $databasesAdded[] = $database->toSql();
            }

            $tables[] = $this->tableChanges(
                $source->has($database->name) ? $source->get($database->name) : new Database($database->name),
                $database,
                $views,
                $changes,
                $dropIfExists,
                $databaseEngines,
            );
        }

        $databasesRemoved = [];

        foreach ($source->all() as $database) {
            if (!$target->has($database->name)) {
                $this->refuseHiddenObjects($database);

                foreach ($database->tables as $table) {
                    $this->refuseTableDrop($table, $views, $changes);
                }

                $databasesRemoved[] = self::dropSql($database, $dropIfExists);
            }
        }

        return new CatalogDiff([
            ...$databasesAdded,
            ...$functionsWritten,
            ...self::viewsRemoved($target, $views, $changes, $dropIfExists),
            ...array_merge(...array_column($tables, 'renamed')),
            ...array_merge(...array_column($tables, 'added')),
            ...array_merge(...array_column($tables, 'changed')),
            ...self::viewsWritten($target, $views, $changes),
            ...array_merge(...array_column($tables, 'columnsRemoved')),
            ...array_merge(...array_column($tables, 'removed')),
            ...$databasesRemoved,
        ]);
    }

    /**
     * @param array<string, MaterializedView|View> $views
     * @param array<string, MaterializedView|View|null> $changes
     * @param null|array<array-key, string> $databaseEngines read once, for the first replicated table
     *
     * @throws InvalidArgumentException
     * @throws QueryException
     * @throws SchemaException
     *
     * @return array{renamed: list<string>, added: list<string>, changed: list<string>, columnsRemoved: list<string>, removed: list<string>}
     */
    private function tableChanges(
        Database $source,
        Database $target,
        array $views,
        array $changes,
        bool $dropIfExists,
        ?array &$databaseEngines,
    ): array {
        $statements = ['renamed' => [], 'added' => [], 'changed' => [], 'columnsRemoved' => [], 'removed' => []];
        $written = [];
        $oldNames = [];

        foreach ($this->renamedTables($source, $target, $written) as $rename) {
            $this->refuseTableRename($target->name, $rename, $views, $changes);
            $oldNames['+' . $rename->addedName] = $rename->removedName;
            $statements['renamed'][] = sprintf(
                'RENAME TABLE %1$s.%2$s TO %1$s.%3$s',
                Identifier::name($target->name),
                Identifier::name($rename->removedName),
                Identifier::name($rename->addedName),
            );
        }

        foreach ($target->tables as $table) {
            $oldName = $oldNames['+' . $table->name] ?? $table->name;

            if (!$source->hasTable($oldName)) {
                $statements['added'][] = $table->toSql();

                continue;
            }

            $old = $source->table($oldName);

            if ($old->withName($table->name)->isEqual($table)) {
                continue;
            }

            [$oldText, $newText] = $this->writtenPair($old, $table, $written);

            if ($old->options->isReplicated()) {
                $databaseEngines ??= $this->databaseEngines();
            }

            $diff = $this->tableDiff($oldText, $newText, $dropIfExists, $databaseEngines[$target->name] ?? 'Atomic');
            $drops = $this->areColumnsDroppedAfterViews($old, $diff, $views, $changes)
                ? array_values($diff->columnDrops)
                : [];
            $statements['changed'] = [
                ...$statements['changed'],
                ...array_values(array_diff($diff->statements, $drops)),
            ];
            $statements['columnsRemoved'] = [...$statements['columnsRemoved'], ...$drops];
        }

        foreach ($source->tables as $table) {
            if (!$target->hasTable($table->name) && !in_array($table->name, $oldNames, true)) {
                $this->refuseTableDrop($table, $views, $changes);
                $statements['removed'][] = self::dropSql($table, $dropIfExists);
            }
        }

        return $statements;
    }

    /**
     * @throws InvalidArgumentException
     * @throws QueryException
     *
     * @return array<array-key, string> by the name of the database
     */
    private function databaseEngines(): array
    {
        $engines = [];

        foreach ($this->client->fetchAll('SELECT name, engine FROM system.databases') as $row) {
            $engines[type_string()->assert($row['name'])] = type_string()->assert($row['engine']);
        }

        return $engines;
    }

    /**
     * @throws InvalidArgumentException
     * @throws QueryException
     * @throws SchemaException
     *
     * @return list<string>
     */
    private function functionsWritten(Catalog $source, Catalog $target): array
    {
        $functions = array_column($source->functions(), null, 'name');
        $statements = [];

        foreach ($target->functions() as $function) {
            if (!array_key_exists($function->name, $functions)) {
                $statements[] = $function->toSql();
            } elseif (
                $functions[$function->name]->expression !== $function->expression
                && !$this->server->isEqualFunction($functions[$function->name], $function)
            ) {
                $statements[] = $function->toSqlOrReplace();
            }
        }

        return $statements;
    }

    /**
     * @param array<string, MaterializedView|View> $views
     * @param array<string, MaterializedView|View|null> $changes
     *
     * @throws InvalidArgumentException
     *
     * @return list<string>
     */
    private static function viewsRemoved(Catalog $target, array $views, array $changes, bool $dropIfExists): array
    {
        $statements = [];

        foreach ($views as $name => $view) {
            if (
                array_key_exists($name, $changes)
                && ($changes[$name] === null || $changes[$name]::class !== $view::class)
                // DROP DATABASE drops the views of a removed database
                && $target->has($view->database ?? '')
            ) {
                $statements[] = self::dropSql($view, $dropIfExists);
            }
        }

        return $statements;
    }

    /**
     * @param array<string, MaterializedView|View> $views
     * @param array<string, MaterializedView|View|null> $changes
     *
     * @throws InvalidArgumentException
     *
     * @return list<string> plain views first
     */
    private static function viewsWritten(Catalog $target, array $views, array $changes): array
    {
        $plain = [];
        $materialized = [];

        foreach (self::views($target) as $name => $view) {
            $isReplaced = array_key_exists($name, $views) && $views[$name]::class === $view::class;

            if ($isReplaced && !array_key_exists($name, $changes)) {
                continue;
            }

            if ($view instanceof View) {
                $plain[] = $isReplaced ? $view->toSqlOrReplace() : $view->toSql();
            } else {
                $materialized[] = $isReplaced
                    ? sprintf(
                        'ALTER TABLE %s.%s MODIFY QUERY %s',
                        Identifier::name($view->database ?? ''),
                        Identifier::name($view->name),
                        $view->definition,
                    )
                    : $view->toSql();
            }
        }

        return [...$plain, ...$materialized];
    }

    /**
     * @throws InvalidArgumentException
     */
    private static function dropSql(Database|MaterializedView|Table|View $object, bool $ifExists): string
    {
        return $ifExists ? $object->toDropSqlIfExists() : $object->toDropSql();
    }

    /**
     * @throws SchemaException
     */
    private static function refuseNames(Catalog $source, Catalog $target): void
    {
        $names = array_column($target->functions(), 'name');

        foreach ($target->all() as $database) {
            $present = $source->has($database->name) ? $source->get($database->name) : null;

            foreach ([...$database->views, ...$database->materializedViews] as $view) {
                $names[] = $database->name . '.' . $view->name;

                if ($present?->hasTable($view->name) === true) {
                    throw SchemaException::objectKind($database->name, $view->name, 'table', 'view');
                }
            }

            foreach ($database->tableNames() as $table) {
                $names[] = $database->name . '.' . $table;
            }

            foreach ([...($present->views ?? []), ...($present->materializedViews ?? [])] as $view) {
                if ($database->hasTable($view->name)) {
                    throw SchemaException::objectKind($database->name, $view->name, 'view', 'table');
                }
            }
        }

        foreach ($source->unmanaged as $name) {
            if (in_array($name, $names, true)) {
                throw SchemaException::unmanaged($name);
            }
        }
    }

    /**
     * @return array<string, MaterializedView|View> by "database.name"
     */
    private static function views(Catalog $catalog): array
    {
        $views = [];

        foreach ($catalog->all() as $database) {
            foreach ([...$database->views, ...$database->materializedViews] as $view) {
                $views[$database->name . '.' . $view->name] = $view;
            }
        }

        return $views;
    }

    /**
     * @param array<string, MaterializedView|View> $views
     * @param array<string, MaterializedView|View|null> $changes
     *
     * @throws InvalidArgumentException
     * @throws QueryException
     * @throws SchemaException
     */
    private function areColumnsDroppedAfterViews(Table $table, TableDiff $diff, array $views, array $changes): bool
    {
        if ($diff->columnDrops === [] && $diff->renamedColumns === []) {
            return false;
        }

        $database = $table->database ?? '';
        $materializedViews = $this->materializedViewsOf($database, $table->name);
        $isAfterViews = false;

        foreach ([...$materializedViews, ...self::viewsOf($table->name, $views)] as $view) {
            $isMaterialized = in_array($view, $materializedViews, true);
            $isKept = !array_key_exists($view, $changes);
            $query = $changes[$view]->definition ?? '';

            foreach ($diff->renamedColumns as $column) {
                if ($isMaterialized || $isKept || TableDiff::canRead($query, $column)) {
                    throw $isMaterialized
                        ? SchemaException::columnRenamedInMaterializedView($database, $table->name, $column, $view)
                        : SchemaException::columnRenamedInView($database, $table->name, $column, $view);
                }
            }

            foreach (array_map(strval(...), array_keys($diff->columnDrops)) as $column) {
                if ($isKept || TableDiff::canRead($query, $column)) {
                    throw $isMaterialized
                        ? SchemaException::columnRemovedInMaterializedView($database, $table->name, $column, $view)
                        : SchemaException::columnRemovedInView($database, $table->name, $column, $view);
                }
            }

            $isAfterViews = $isAfterViews || $query !== '';
        }

        return $isAfterViews;
    }

    /**
     * @throws InvalidArgumentException
     * @throws QueryException
     *
     * @return list<string>
     */
    private function materializedViewsOf(string $database, string $table): array
    {
        $names = [];

        // the server knows views that the catalog does not show
        foreach ($this->client->fetchAll('SELECT database, name FROM system.tables'
        . ' WHERE (target_database = {database:String} AND target_table = {table:String})'
        . ' OR (database, name) IN (SELECT arrayJoin(arrayZip(dependencies_database, dependencies_table))'
        . ' FROM system.tables WHERE database = {database:String} AND name = {table:String})'
        . ' ORDER BY database, name', ['database' => $database, 'table' => $table]) as $row) {
            $names[] = type_string()->assert($row['database']) . '.' . type_string()->assert($row['name']);
        }

        return $names;
    }

    /**
     * @throws InvalidArgumentException
     * @throws QueryException
     * @throws SchemaException
     */
    private function refuseHiddenObjects(Database $database): void
    {
        $names = [];

        foreach ($this->client->fetchAll('SELECT name FROM system.tables WHERE database = {database:String} AND NOT match(name, {own:String}) ORDER BY name', [
            'database' => $database->name,
            'own' => ClientCatalogProvider::COMPARATOR_NAME_PATTERN,
        ]) as $row) {
            $names[] = type_string()->assert($row['name']);
        }

        $hidden = array_values(array_diff(
            $names,
            $database->tableNames(),
            array_column($database->views, 'name'),
            array_column($database->materializedViews, 'name'),
        ));

        if ($hidden !== []) {
            throw SchemaException::databaseWithHiddenObjects($database->name, $hidden);
        }
    }

    /**
     * @param array<string, MaterializedView|View> $views
     * @param array<string, MaterializedView|View|null> $changes
     *
     * @throws InvalidArgumentException
     * @throws QueryException
     * @throws SchemaException
     */
    private function refuseTableRename(string $database, RenameCandidate $rename, array $views, array $changes): void
    {
        $materializedViews = $this->materializedViewsOf($database, $rename->removedName);

        if ($materializedViews !== []) {
            throw SchemaException::tableRenamedInMaterializedView(
                $database,
                $rename->removedName,
                $rename->addedName,
                $materializedViews[0],
            );
        }

        foreach (self::viewsOf($rename->removedName, $views) as $view) {
            if (
                !array_key_exists($view, $changes)
                || TableDiff::mentions($changes[$view]->definition ?? '', $rename->removedName)
            ) {
                throw SchemaException::tableRenamedInView($database, $rename->removedName, $rename->addedName, $view);
            }
        }
    }

    /**
     * @param array<string, MaterializedView|View> $views
     * @param array<string, MaterializedView|View|null> $changes
     *
     * @throws InvalidArgumentException
     * @throws QueryException
     * @throws SchemaException
     */
    private function refuseTableDrop(Table $table, array $views, array $changes): void
    {
        $database = $table->database ?? '';
        $materializedViews = $this->materializedViewsOf($database, $table->name);

        foreach ([...$materializedViews, ...self::viewsOf($table->name, $views)] as $view) {
            $change = $changes[$view] ?? null;

            if (
                !array_key_exists($view, $changes)
                || TableDiff::mentions($change->definition ?? '', $table->name)
                || $change instanceof MaterializedView && self::targetTable($change) === $database . '.' . $table->name
            ) {
                throw in_array($view, $materializedViews, true)
                    ? SchemaException::tableRemovedInMaterializedView($database, $table->name, $view)
                    : SchemaException::tableRemovedInView($database, $table->name, $view);
            }
        }
    }

    /**
     * @param array<string, Table> $written the tables that the server wrote, "-" and "+" before the name
     *
     * @throws InvalidArgumentException
     * @throws QueryException
     * @throws SchemaException
     *
     * @return list<RenameCandidate>
     */
    private function renamedTables(Database $source, Database $target, array &$written): array
    {
        if (!$this->renameStrategy->allowsRenames()) {
            return [];
        }

        $equal = [];
        $candidates = [];

        foreach ($target->tables as $added) {
            if ($source->hasTable($added->name)) {
                continue;
            }

            foreach ($source->tables as $removed) {
                if ($target->hasTable($removed->name) || !self::isMostlyEqual($removed, $added, withTypes: false)) {
                    continue;
                }

                $isEqual = $removed->withName($added->name)->isEqual($added);

                if (
                    !$isEqual
                    && (
                        $removed->columnNames() === $added->columnNames()
                        || !self::isMostlyEqual($removed, $added, withTypes: true)
                    )
                ) {
                    [$old, $new] = $this->writtenPair($removed, $added, $written);

                    if (!self::isMostlyEqual($old, $new, withTypes: true)) {
                        continue;
                    }

                    $isEqual = $old->withName($new->name)->isEqual($new);
                }

                $candidate = new RenameCandidate($added->name, $removed->name);
                $candidates[] = $candidate;

                if ($isEqual) {
                    $equal[] = $candidate;
                }
            }
        }

        $matches = [];

        foreach ($equal as $pair) {
            if (
                count(array_filter($equal, static fn(RenameCandidate $other): bool => self::isShared($other, $pair)))
                === 1
            ) {
                $matches[] = $pair;
            }
        }

        return [
            ...$matches,
            ...$this->renameStrategy->resolve(array_values(array_filter($candidates, static function (
                RenameCandidate $candidate,
            ) use ($matches): bool {
                foreach ($matches as $match) {
                    if (self::isShared($candidate, $match)) {
                        return false;
                    }
                }

                return true;
            }))),
        ];
    }

    private static function isShared(RenameCandidate $candidate, RenameCandidate $pair): bool
    {
        return $candidate->addedName === $pair->addedName || $candidate->removedName === $pair->removedName;
    }

    private static function isMostlyEqual(Table $removed, Table $added, bool $withTypes): bool
    {
        $equal = 0;

        foreach ($added->columns as $column) {
            if (
                $removed->hasColumn($column->name)
                && (!$withTypes || $removed->column($column->name)->type === $column->type)
            ) {
                $equal++;
            }
        }

        return $equal > (max(count($removed->columns), count($added->columns)) * self::EQUAL_COLUMNS_OF_A_RENAME);
    }

    /**
     * @throws InvalidArgumentException
     * @throws SchemaException
     */
    private function tableDiff(Table $source, Table $target, bool $dropIfExists, string $databaseEngine): TableDiff
    {
        $database = $target->database ?? '';

        try {
            return TableDiff::between(
                $database,
                $source,
                $target,
                $this->renameStrategy,
                $dropIfExists,
                $databaseEngine,
            );
        } catch (SchemaException $e) {
            throw $source->name === $target->name
                ? $e
                : SchemaException::renamedTable($database, $source->name, $target->name, $e);
        }
    }

    /**
     * @param array<string, Table> $written
     *
     * @throws InvalidArgumentException
     * @throws QueryException
     * @throws SchemaException
     *
     * @return array{Table, Table}
     */
    private function writtenPair(Table $source, Table $target, array &$written): array
    {
        $database = $target->database ?? '';
        $old = $written['-' . $source->name] ??= $this->server->writtenTable($database, $source);

        return [$old, $written['+' . $target->name] ??= $this->server->writtenTarget($database, $old, $target)];
    }

    /**
     * @param array<string, MaterializedView|View> $views
     * @param array<string, MaterializedView|View> $targets
     *
     * @throws InvalidArgumentException
     * @throws QueryException
     * @throws SchemaException
     *
     * @return array<string, MaterializedView|View|null> only the changed views, null for a removed one
     */
    private function viewChanges(array $views, array $targets): array
    {
        $changes = [];

        foreach ($views as $name => $view) {
            $target = $targets[$name] ?? null;

            if ($target === null || $target::class !== $view::class) {
                $changes[$name] = $target;

                continue;
            }

            if ($view instanceof MaterializedView && $target instanceof MaterializedView) {
                $from = self::targetTable($view);
                $to = self::targetTable($target);

                if ($from !== $to) {
                    throw SchemaException::materializedViewTarget($name, $from, $to);
                }
            }

            if (
                $view->definition !== $target->definition
                && !$this->server->isEqualView(
                    new View($view->name, $view->definition, $view->database),
                    new View($target->name, $target->definition, $target->database),
                )
            ) {
                $changes[$name] = $target;
            }
        }

        return $changes;
    }

    private static function targetTable(MaterializedView $view): string
    {
        return str_contains($view->targetTable, '.')
            ? $view->targetTable
            : ($view->database ?? '') . '.' . $view->targetTable;
    }

    /**
     * @param array<string, MaterializedView|View> $views
     *
     * @return list<string> names of the plain views whose query has the name of the table
     */
    private static function viewsOf(string $table, array $views): array
    {
        $names = [];

        foreach (array_filter(
            $views,
            static fn(MaterializedView|View $view): bool => $view instanceof View,
        ) as $name => $view) {
            if (TableDiff::mentions($view->definition, $table)) {
                $names[] = $name;
            }
        }

        return $names;
    }
}
