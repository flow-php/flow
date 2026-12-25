<?php

declare(strict_types=1);

namespace Flow\ClickHouse\Exception;

use RuntimeException;

use function array_slice;
use function count;
use function implode;
use function preg_match;
use function sprintf;
use function strtoupper;

final class SchemaException extends RuntimeException
{
    private const int LISTED_OBJECTS = 10;

    /**
     * @param string $kind table, view or function
     */
    public static function cannotCompare(string $kind, string $name, string $user, QueryException $previous): self
    {
        return new self(
            sprintf(
                'Flow cannot compare %1$s "%2$s": the user "%3$s" has no right to create a %1$s (code %4$d), and the server must write both texts to compare them. Grant CREATE %5$s and DROP %5$s, or exclude the %1$s.',
                $kind,
                $name,
                $user,
                $previous->getCode(),
                strtoupper($kind),
            ),
            previous: $previous,
        );
    }

    public static function columnInKey(string $database, string $table, string $column, string $change): self
    {
        return new self(sprintf(
            'Column "%s.%s.%s" is part of a key, so ClickHouse cannot %s. Create a new table, stop the writers, copy the rows, then swap both tables. Write these steps in an own migration.',
            $database,
            $table,
            $column,
            $change,
        ));
    }

    public static function columnInProjection(
        string $database,
        string $table,
        string $column,
        string $projection,
        string $change,
    ): self {
        return new self(sprintf(
            'Column "%1$s.%2$s.%3$s" is used by projection "%4$s", so ClickHouse cannot %5$s it. Drop the projection, %5$s the column and add the projection again in an own migration.',
            $database,
            $table,
            $column,
            $projection,
            $change,
        ));
    }

    public static function columnKind(string $database, string $table, string $column, string $from, string $to): self
    {
        return new self(sprintf(
            'Column "%s.%s.%s" cannot change from %s to %s: ClickHouse stores values only for one of the two, so values would be lost or made up. Add a new column and copy the values in an own migration.',
            $database,
            $table,
            $column,
            $from,
            $to,
        ));
    }

    public static function columnType(string $database, string $table, string $column, string $from, string $to): self
    {
        return new self(sprintf(
            'Column "%s.%s.%s" cannot change from %s to %s: %s. The change could alter values or block the table. Add a new column and copy the values in an own migration.',
            $database,
            $table,
            $column,
            $from,
            $to,
            self::reasonOf($from, $to),
        ));
    }

    public static function columnTypeInMemory(
        string $database,
        string $table,
        string $column,
        string $from,
        string $to,
    ): self {
        return new self(sprintf(
            'Column "%s.%s.%s" cannot change from %s to %s in a table with engine Memory: rows from before the column was added would change. Create the table again in an own migration.',
            $database,
            $table,
            $column,
            $from,
            $to,
        ));
    }

    public static function columnRemovedInMaterializedView(
        string $database,
        string $table,
        string $column,
        string $view,
    ): self {
        return new self(sprintf(
            'Column "%s.%s.%s" cannot be removed: %s. Change the view in the same target so that it does not use the column, or write the change in an own migration.',
            $database,
            $table,
            $column,
            self::useOfMaterializedView($view),
        ));
    }

    public static function columnRemovedInView(string $database, string $table, string $column, string $view): self
    {
        return new self(sprintf(
            'Column "%s.%s.%s" cannot be removed: %s. Change the view in the same target so that it does not use the column, or write the change in an own migration.',
            $database,
            $table,
            $column,
            self::useOfView($view),
        ));
    }

    public static function columnRenamedInMaterializedView(
        string $database,
        string $table,
        string $column,
        string $view,
    ): self {
        return new self(sprintf(
            'Column "%s.%s.%s" cannot be renamed: %s. Write the change in an own migration.',
            $database,
            $table,
            $column,
            self::useOfMaterializedView($view),
        ));
    }

    public static function columnRenamedInView(string $database, string $table, string $column, string $view): self
    {
        return new self(sprintf(
            'Column "%s.%s.%s" cannot be renamed: %s. Change the view in the same target so that it does not use the column, or write the change in an own migration.',
            $database,
            $table,
            $column,
            self::useOfView($view),
        ));
    }

    /**
     * @param list<string> $objects
     */
    public static function databaseWithHiddenObjects(string $database, array $objects): self
    {
        return new self(sprintf(
            'Database "%s" is not in the target catalog, but it has objects that the source catalog does not show: %s. DROP DATABASE would drop them too. Add the database to the target, or drop it in an own migration.',
            $database,
            implode(', ', array_slice($objects, 0, self::LISTED_OBJECTS))
                . (
                    count($objects) > self::LISTED_OBJECTS
                        ? sprintf(' and %d more', count($objects) - self::LISTED_OBJECTS)
                        : ''
                ),
        ));
    }

    public static function materializedViewTarget(string $view, string $from, string $to): self
    {
        return new self(sprintf(
            'Materialized view "%s" cannot change its target table from %s to %s: rows that arrive between the DROP and the CREATE would be lost. Write the steps in an own migration.',
            $view,
            $from,
            $to,
        ));
    }

    public static function objectKind(string $database, string $name, string $from, string $to): self
    {
        return new self(sprintf(
            '"%1$s.%2$s" is a %3$s and cannot become a %4$s in one step. Remove the %3$s in one migration and add the %4$s in the next one.',
            $database,
            $name,
            $from,
            $to,
        ));
    }

    public static function renamedTable(string $database, string $oldName, string $newName, self $previous): self
    {
        return new self(
            sprintf(
                '%1$s Flow takes "%2$s.%4$s" for the renamed table "%2$s.%3$s". If this is a new table and not a rename, compare with new NoRenameStrategy().',
                $previous->getMessage(),
                $database,
                $oldName,
                $newName,
            ),
            previous: $previous,
        );
    }

    public static function tableRemovedInMaterializedView(string $database, string $table, string $view): self
    {
        return new self(sprintf(
            'Table "%s.%s" cannot be removed: %s. Change or remove the view in the same target, or write the change in an own migration.',
            $database,
            $table,
            self::useOfMaterializedView($view),
        ));
    }

    public static function tableRemovedInView(string $database, string $table, string $view): self
    {
        return new self(sprintf(
            'Table "%s.%s" cannot be removed: %s. Change or remove the view in the same target, or write the change in an own migration.',
            $database,
            $table,
            self::useOfView($view),
        ));
    }

    public static function tableRenamedInMaterializedView(
        string $database,
        string $table,
        string $newName,
        string $view,
    ): self {
        return new self(sprintf(
            'Table "%s.%s" cannot be renamed to "%s": the materialized view "%s" uses the table by its name, and new rows would be lost. Write the rename and the new view in an own migration.',
            $database,
            $table,
            $newName,
            $view,
        ));
    }

    public static function tableRenamedInView(string $database, string $table, string $newName, string $view): self
    {
        return new self(sprintf(
            'Table "%s.%s" cannot be renamed to "%s": the view "%s" uses the table by its name, and its next read would fail. Write the rename and the new view in an own migration.',
            $database,
            $table,
            $newName,
            $view,
        ));
    }

    public static function unmanaged(string $name): self
    {
        return new self(sprintf(
            '"%s" is in the target catalog, but the server has an object with this name that Flow cannot describe. Remove it from the target, or drop the object on the server in an own migration.',
            $name,
        ));
    }

    /**
     * @param list<string> $databases
     */
    public static function databaseNotInCatalog(string $name, array $databases): self
    {
        return new self(sprintf(
            'The catalog has no database "%s". Its databases: %s.',
            $name,
            $databases === [] ? 'none' : implode(', ', $databases),
        ));
    }

    public static function dictionary(string $database, string $name): self
    {
        return new self(sprintf(
            '"%1$s.%2$s" is a Dictionary, and the catalog cannot describe it. Exclude it with clickhouse_exclude_exact(\'%2$s\').',
            $database,
            $name,
        ));
    }

    /**
     * @param list<string> $forms that the engine takes
     */
    public static function engineWithoutForm(
        string $database,
        string $table,
        string $engine,
        string $form,
        array $forms,
    ): self {
        return new self(sprintf(
            'Flow cannot write %s for table "%s.%s": %s. Drop and create the table in an own migration.',
            $form,
            $database,
            $table,
            $forms === []
                ? 'Flow knows no safe ALTER for its engine ' . $engine
                : sprintf('its engine %s takes only %s', $engine, implode(', ', $forms)),
        ));
    }

    public static function ephemeralToPlain(string $database, string $table, string $column): self
    {
        return new self(sprintf(
            'Column "%s.%s.%s" cannot change from EPHEMERAL to a plain column: ClickHouse has no statement for it. Drop the column and add it again in an own migration.',
            $database,
            $table,
            $column,
        ));
    }

    public static function functionNotFound(string $name): self
    {
        return new self(sprintf(
            'Function "%s" does not exist. Check the name. Only a function made with CREATE FUNCTION can be read.',
            $name,
        ));
    }

    public static function functionNotSupported(string $name, string $query): self
    {
        return new self(sprintf(
            'Function "%1$s" has a text that Flow does not know: %2$s. Exclude it with clickhouse_exclude_exact(\'%1$s\').',
            $name,
            $query,
        ));
    }

    public static function hiddenSecret(string $database, string $table): self
    {
        return new self(sprintf(
            'Table "%1$s.%2$s" has a secret that the server hides as [HIDDEN], so the catalog cannot describe it. Exclude it with clickhouse_exclude_exact(\'%2$s\').',
            $database,
            $table,
        ));
    }

    public static function indexGranularity(string $database, string $table, string $from, string $to): self
    {
        return new self(sprintf(
            'ClickHouse cannot change the setting index_granularity of table "%s.%s" from %s to %s. The table must be created again. Write the steps in an own migration.',
            $database,
            $table,
            $from,
            $to,
        ));
    }

    public static function layoutChanged(string $database, string $table, string $part, string $from, string $to): self
    {
        return new self(sprintf(
            'ClickHouse cannot change %s of table "%s.%s" from %s to %s and keep its data. Create a new table, stop the writers, copy the rows, then swap both tables. Write these steps in an own migration.',
            $part,
            $database,
            $table,
            $from,
            $to,
        ));
    }

    public static function partNotSupported(string $database, string $table, string $part, string $written): self
    {
        return new self(sprintf(
            'Table "%1$s.%2$s" has a part that the catalog cannot hold. The server has: %3$s. The catalog can write: %4$s. Exclude the table with clickhouse_exclude_exact(\'%2$s\').',
            $database,
            $table,
            $part,
            $written,
        ));
    }

    public static function replicatedTable(string $database, string $table, string $form): self
    {
        return new self(sprintf(
            'Table "%s.%s" is replicated, and ClickHouse keeps %s on one replica only. Run it with ON CLUSTER in an own migration.',
            $database,
            $table,
            $form,
        ));
    }

    public static function tableNotFound(string $database, string $table): self
    {
        return new self(sprintf(
            'Table "%1$s.%2$s" does not exist. Check the name and the database of the connection.',
            $database,
            $table,
        ));
    }

    /**
     * @param list<string> $tables
     */
    public static function tableNotInCatalog(string $database, string $table, array $tables): self
    {
        return new self(sprintf(
            'Database "%s" has no table "%s" in the catalog. Its tables: %s.',
            $database,
            $table,
            $tables === [] ? 'none' : implode(', ', $tables),
        ));
    }

    public static function unknownPart(string $database, string $table, string $part): self
    {
        return new self(sprintf(
            'Table "%1$s.%2$s" has a part that Flow does not know: %3$s. Exclude the table with clickhouse_exclude_exact(\'%2$s\').',
            $database,
            $table,
            $part,
        ));
    }

    public static function viewIsBroken(string $database, string $name, QueryException $previous): self
    {
        return new self(
            sprintf(
                'Flow cannot compare view "%s.%s", because the server refuses its present query. Repair or drop the view first. %s',
                $database,
                $name,
                $previous->getMessage(),
            ),
            previous: $previous,
        );
    }

    public static function view(string $database, string $name): self
    {
        return new self(sprintf(
            '"%1$s.%2$s" is a View, not a table. Read it with clickhouse_client_catalog_provider().',
            $database,
            $name,
        ));
    }

    public static function viewNotSupported(string $database, string $name): self
    {
        return new self(sprintf(
            '"%1$s.%2$s" is a view that the catalog cannot describe. Exclude it with clickhouse_exclude_exact(\'%2$s\').',
            $database,
            $name,
        ));
    }

    private static function reasonOf(string $from, string $to): string
    {
        $nullable = '/^(?:LowCardinality\()?Nullable\(/';
        $isNumber = '/^(?:Nullable\()?U?Int\d+\)?$/D';
        $isEnum = '/^(?:Nullable\()?Enum(?:8|16)\(/';

        return match (true) {
            preg_match($nullable, $from) === 1 && preg_match($nullable, $to) !== 1 => 'the new type has no NULL',
            preg_match($isNumber, $from) === 1 && preg_match($isNumber, $to) === 1
                => 'a value can be outside the new range',
            preg_match($isEnum, $from) === 1 && preg_match($isEnum, $to) === 1
                => 'an old name of the Enum is missing or has another number',
            default => 'Flow cannot prove that each value keeps its meaning',
        };
    }

    private static function useOfMaterializedView(string $view): string
    {
        return sprintf('the materialized view "%s" uses the table, and its next INSERT could fail or lose rows', $view);
    }

    private static function useOfView(string $view): string
    {
        return sprintf('the view "%s" reads from the table, and its next read could fail', $view);
    }
}
