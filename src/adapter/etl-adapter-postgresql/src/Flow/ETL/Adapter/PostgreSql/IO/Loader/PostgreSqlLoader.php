<?php

declare(strict_types=1);

namespace Flow\ETL\Adapter\PostgreSql\IO\Loader;

use Flow\ETL\Adapter\PostgreSql\IO\Loader\LoaderOptions\DeleteOptions;
use Flow\ETL\Adapter\PostgreSql\IO\Loader\LoaderOptions\InsertOptions;
use Flow\ETL\Adapter\PostgreSql\IO\Loader\LoaderOptions\UpdateOptions;
use Flow\ETL\Adapter\PostgreSql\IO\Loader\QueryBuilder\DeleteQueryBuilder;
use Flow\ETL\Adapter\PostgreSql\IO\Loader\QueryBuilder\InsertQueryBuilder;
use Flow\ETL\Adapter\PostgreSql\IO\Loader\QueryBuilder\UpdateQueryBuilder;
use Flow\ETL\Adapter\PostgreSql\Values\Schema\TypesMap;
use Flow\ETL\Foundation\Describe\Description;
use Flow\ETL\Foundation\Describe\Rebuild;
use Flow\ETL\Foundation\Exception\InvalidArgumentException;
use Flow\ETL\Foundation\Exception\RuntimeException;
use Flow\ETL\IO\Loader\Datastore\DatastoreLoader;
use Flow\ETL\Values\Column\Backend;
use Flow\ETL\Values\Rows;
use Flow\PostgreSql\Client\Client;
use Flow\PostgreSql\Client\Types\Converter\ConvertedArrayConverter;
use Flow\PostgreSql\Client\Types\ValueConverter;
use Flow\PostgreSql\Client\Types\ValueType;
use Flow\PostgreSql\QueryBuilder\QualifiedIdentifier;
use Flow\PostgreSql\QueryBuilder\Sql;
use SensitiveParameter;
use Throwable;

use function array_map;
use function Flow\PostgreSql\DSL\and_;
use function Flow\PostgreSql\DSL\cast;
use function Flow\PostgreSql\DSL\col;
use function Flow\PostgreSql\DSL\column_type_custom;
use function Flow\PostgreSql\DSL\cte;
use function Flow\PostgreSql\DSL\eq;
use function Flow\PostgreSql\DSL\gt;
use function Flow\PostgreSql\DSL\is_true;
use function Flow\PostgreSql\DSL\literal;
use function Flow\PostgreSql\DSL\not_;
use function Flow\PostgreSql\DSL\select;
use function Flow\PostgreSql\DSL\table;
use function Flow\PostgreSql\DSL\with;
use function Flow\Types\DSL\type_string;
use function implode;
use function intdiv;
use function max;
use function sprintf;
use function str_replace;
use function str_starts_with;
use function substr;

/**
 * Only INSERT is chunked: UPDATE/DELETE issue one statement per row and never reach the bind cap.
 */
final class PostgreSqlLoader implements DatastoreLoader
{
    /** @var null|array<string, ValueConverter> */
    private ?array $tableColumnConverters = null;

    private ?DeleteOptions $deleteOptions = null;

    private ?PostgreSqlEncoder $encoder = null;

    private ?InsertOptions $insertOptions = null;

    private Operation $operation = Operation::INSERT;

    private ?UpdateOptions $updateOptions = null;

    public function __construct(
        private readonly Client $client,
        private readonly string $table,
        private TypesMap $typesMap = new TypesMap(),
    ) {
        $converters = $this->client->converters();

        if ($converters->reader(ValueType::TEXT->typeName()) === null) {
            $converters->register(new EnumConverter());
        }

        if ($converters->reader(ValueType::XML->typeName()) === null) {
            $converters->register(new XMLConverter());
        }
    }

    public static function fromDescription(#[SensitiveParameter] array $data, Rebuild $rebuild): static
    {
        throw InvalidArgumentException::because('%s holds live state and is never described', self::class);
    }

    public function collection(): string
    {
        return $this->table;
    }

    public function describe(): ?Description
    {
        return null;
    }

    public function load(Rows $rows, Backend $backend): void
    {
        $this->refuseUnreadOptions();

        if ($rows->count() === 0) {
            return;
        }

        match ($this->operation) {
            Operation::INSERT => $this->insertRows($rows),
            Operation::UPDATE => $this->updateRows($rows),
            Operation::DELETE => $this->deleteRows($rows),
        };
    }

    public function withDeleteOptions(DeleteOptions $options): self
    {
        $this->deleteOptions = $options;

        return $this;
    }

    public function withInsertOptions(InsertOptions $options): self
    {
        $this->insertOptions = $options;

        return $this;
    }

    public function withOperation(Operation $operation): self
    {
        $this->operation = $operation;

        return $this;
    }

    public function withTypesMap(TypesMap $typesMap): self
    {
        $this->typesMap = $typesMap;

        return $this;
    }

    public function withUpdateOptions(UpdateOptions $options): self
    {
        $this->updateOptions = $options;

        return $this;
    }

    private function columnConverters(): ColumnConverters
    {
        return new ColumnConverters(
            $this->tableColumnConverters ??= $this->readTableColumnConverters(),
            $this->client->converters(),
            $this->typesMap,
        );
    }

    /**
     * @return array<string, ValueConverter>
     */
    private function readTableColumnConverters(): array
    {
        $converters = $this->client->converters();

        if ($converters->readerTypeNames() === []) {
            return [];
        }

        $columnConverters = [];

        foreach ($this->client->fetchAll($this->columnTypesQuery()) as $row) {
            $column = type_string()->assert($row['column_name']);
            $typeName = type_string()->assert($row['type_name']);
            $reader = $converters->reader($typeName);
            $elementReader = str_starts_with($typeName, '_') ? $converters->reader(substr($typeName, 1)) : null;

            if ($reader !== null) {
                $columnConverters[$column] = $reader;
            } elseif ($elementReader !== null) {
                $columnConverters[$column] = new ConvertedArrayConverter($elementReader, substr($typeName, 1));
            }
        }

        return $columnConverters;
    }

    private function columnTypesQuery(): Sql
    {
        $table = implode('.', array_map(
            static fn(string $part): string => '"' . str_replace('"', '""', $part) . '"',
            QualifiedIdentifier::parse($this->table)->parts(),
        ));

        $columns = select(col('attname', 'a')->as('column_name'), col('typname', 't'), col('typbasetype', 't'))
            ->from(table('pg_attribute', 'pg_catalog')->as('a'))
            ->join(table('pg_type', 'pg_catalog')->as('t'), eq(col('oid', 't'), col('atttypid', 'a')))
            ->where(and_(
                eq(col('attrelid', 'a'), cast(literal($table), column_type_custom('regclass'))),
                gt(col('attnum', 'a'), literal(0)),
                not_(is_true(col('attisdropped', 'a'))),
            ));
        $baseTypes = select(col('column_name', 'c'), col('typname', 'b'), col('typbasetype', 'b'))
            ->from(table('column_types')->as('c'))
            ->join(table('pg_type', 'pg_catalog')->as('b'), eq(col('oid', 'b'), col('base_type', 'c')));

        // a result column of a domain type is reported with the final base type, so the write uses that type too
        return with(cte('column_types', $columns->unionAll($baseTypes), ['column_name', 'type_name', 'base_type']))
            ->recursive()
            ->select(col('column_name'), col('type_name'))
            ->from(table('column_types'))
            ->where(eq(col('base_type'), literal(0)));
    }

    private function encoder(): PostgreSqlEncoder
    {
        return $this->encoder ??= new PostgreSqlEncoder();
    }

    private function deleteRows(Rows $rows): void
    {
        $deleteOptions = $this->deleteOptions;

        if ($deleteOptions === null) {
            throw new RuntimeException('DeleteOptions must be set for DELETE operation');
        }

        $builder = new DeleteQueryBuilder($this->table);
        $schema = $rows->schema();
        $columnConverters = $this->columnConverters();

        foreach ($this->encoder()->encode($rows) as $values) {
            [$query, $params] = $builder->build($values, $schema, $columnConverters, $deleteOptions);
            $this->client->execute($query, $params);
        }
    }

    private function insertRows(Rows $rows): void
    {
        $columnConverters = $this->columnConverters();
        // PQ_QUERY_PARAM_MAX_LIMIT: an INSERT binds one parameter per column per row
        $maxRows = max(1, intdiv(65_535, $rows->schema()->count()));

        if ($rows->count() <= $maxRows) {
            $builder = new InsertQueryBuilder($this->table);
            [$query, $params] = $builder->build(
                $this->encoder()->columns($rows),
                $rows->count(),
                $rows->schema(),
                $columnConverters,
                $this->insertOptions,
            );
            $this->client->execute($query, $params);

            return;
        }

        // the same nesting check the cursor extractor uses, so a transactional wrapper keeps owning its transaction
        $ownTransaction = $this->client->getTransactionNestingLevel() === 0;

        if ($ownTransaction) {
            $this->client->beginTransaction();
        }

        try {
            foreach ($rows->chunks($maxRows) as $chunk) {
                $builder = new InsertQueryBuilder($this->table);
                [$query, $params] = $builder->build(
                    $this->encoder()->columns($chunk),
                    $chunk->count(),
                    $chunk->schema(),
                    $columnConverters,
                    $this->insertOptions,
                );
                $this->client->execute($query, $params);
            }

            if ($ownTransaction) {
                $this->client->commit();
            }
        } catch (Throwable $failure) {
            if ($ownTransaction) {
                $this->client->rollBack();
            }

            throw $failure;
        }
    }

    private function refuseUnreadOptions(): void
    {
        if ($this->insertOptions !== null && $this->operation !== Operation::INSERT) {
            throw new RuntimeException(sprintf(
                'InsertOptions are set, but the operation %s does not read them. Call ->withOperation(Operation::INSERT), or remove ->withInsertOptions().',
                $this->operation->name,
            ));
        }

        if ($this->updateOptions !== null && $this->operation !== Operation::UPDATE) {
            throw new RuntimeException(sprintf(
                'UpdateOptions are set, but the operation %s does not read them. Call ->withOperation(Operation::UPDATE), or remove ->withUpdateOptions().',
                $this->operation->name,
            ));
        }

        if ($this->deleteOptions !== null && $this->operation !== Operation::DELETE) {
            throw new RuntimeException(sprintf(
                'DeleteOptions are set, but the operation %s does not read them. Call ->withOperation(Operation::DELETE), or remove ->withDeleteOptions().',
                $this->operation->name,
            ));
        }
    }

    private function updateRows(Rows $rows): void
    {
        $updateOptions = $this->updateOptions;

        if ($updateOptions === null) {
            throw new RuntimeException('UpdateOptions must be set for UPDATE operation');
        }

        $builder = new UpdateQueryBuilder($this->table);
        $schema = $rows->schema();
        $columnConverters = $this->columnConverters();

        foreach ($this->encoder()->encode($rows) as $values) {
            [$query, $params] = $builder->build($values, $schema, $columnConverters, $updateOptions);

            if ($query !== null) {
                $this->client->execute($query, $params);
            }
        }
    }
}
