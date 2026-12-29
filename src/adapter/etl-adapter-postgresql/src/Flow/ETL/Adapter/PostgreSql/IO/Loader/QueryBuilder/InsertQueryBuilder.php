<?php

declare(strict_types=1);

namespace Flow\ETL\Adapter\PostgreSql\IO\Loader\QueryBuilder;

use Flow\ETL\Adapter\PostgreSql\Foundation\Exception\TypeMappingException;
use Flow\ETL\Adapter\PostgreSql\IO\Loader\LoaderOptions\InsertOptions;
use Flow\ETL\Adapter\PostgreSql\IO\Loader\TableConverters;
use Flow\ETL\Foundation\Exception\InvalidArgumentException;
use Flow\PostgreSql\Client\ConvertedParameters;
use Flow\PostgreSql\Client\Exception\ValueConversionException;
use Flow\PostgreSql\QueryBuilder\Insert\BulkInsert;
use Flow\PostgreSql\QueryBuilder\Sql;

use function array_keys;
use function count;
use function Flow\PostgreSql\DSL\bulk_insert;
use function Flow\PostgreSql\DSL\conflict_columns;
use function Flow\PostgreSql\DSL\conflict_constraint;
use function sprintf;

final readonly class InsertQueryBuilder
{
    public function __construct(
        private string $table,
    ) {}

    /**
     * Every value already in PostgreSQL's text form. Parameters are bound row by row, read straight from the columns.
     *
     * @param array<string, list<mixed>> $columns every column's encoded values, $count of them each
     *
     * @throws InvalidArgumentException a column that does not hold $count values
     * @throws TypeMappingException a value that the converter of its column refuses
     *
     * @return array{Sql, ConvertedParameters}
     */
    public function build(
        array $columns,
        int $count,
        TableConverters $tableConverters,
        ?InsertOptions $options = null,
    ): array {
        foreach ($columns as $name => $values) {
            if (count($values) !== $count) {
                throw new InvalidArgumentException(sprintf(
                    'Column "%s" holds %d values, the insert %d rows',
                    $name,
                    count($values),
                    $count,
                ));
            }
        }

        $names = $count === 0 ? [] : array_keys($columns);
        $params = [];
        $columnConverters = [];

        foreach ($names as $column) {
            $columnConverters[$column] = $tableConverters->forColumn($column);
        }

        $column = '';
        $value = null;

        try {
            for ($i = 0; $i < $count; $i++) {
                foreach ($names as $column) {
                    // @mago-ignore analysis:mixed-assignment
                    $value = $columns[$column][$i];
                    $params[] = $value === null ? null : $columnConverters[$column]->toDatabase($value);
                }
            }
        } catch (ValueConversionException $e) {
            throw $tableConverters->refused($column, $value, $e);
        }

        return [$this->query($names, $count, $options), new ConvertedParameters($params)];
    }

    /**
     * @param list<string> $columns
     */
    private function query(array $columns, int $rows, ?InsertOptions $options): BulkInsert
    {
        $query = bulk_insert($this->table, $columns, $rows);

        if ($options !== null && $options->hasConflictHandling()) {
            return $this->applyConflictHandling($query, $options);
        }

        return $query;
    }

    private function applyConflictHandling(BulkInsert $query, InsertOptions $options): BulkInsert
    {
        if ($options->skipConflicts) {
            return $query->onConflictDoNothing();
        }

        $conflictTarget = null;

        if ($options->conflictColumns !== []) {
            $conflictTarget = conflict_columns($options->conflictColumns);
        } elseif ($options->conflictConstraint !== null) {
            $conflictTarget = conflict_constraint($options->conflictConstraint);
        }

        if ($conflictTarget === null) {
            return $query;
        }

        return $query->onConflictDoUpdate(
            $conflictTarget,
            $options->updateColumns !== [] ? $options->updateColumns : null,
        );
    }
}
