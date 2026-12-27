<?php

declare(strict_types=1);

namespace Flow\ETL\Adapter\ClickHouse\IO\Extractor;

use Flow\ClickHouse\Client\Client;
use Flow\ClickHouse\Client\Transport;
use Flow\ClickHouse\Exception\QueryException;
use Flow\ClickHouse\Exception\TypeMappingException;
use Flow\ClickHouse\Schema\Column;
use Flow\ETL\Adapter\ClickHouse\Values\Schema\SchemaConverter;
use Flow\ETL\Foundation\Exception\SchemaMismatchException;
use Flow\ETL\Foundation\Exception\SchemaNotDerivableException;
use Flow\ETL\Values\Cardinality;
use Flow\ETL\Values\Column\Backend;
use Flow\ETL\Values\Rows;
use Flow\ETL\Values\Rows\RowsBuilder;
use Flow\ETL\Values\Schema;

use function count;
use function min;
use function rtrim;
use function sprintf;

use const INF;

/**
 * @import-type Parameter from Transport
 */
final class DescribedQuery
{
    /** @var null|list<array{name: string, type: string}> */
    private ?array $columns = null;

    private ?SchemaNotDerivableException $refusal = null;

    private ?Schema $schema = null;

    /**
     * @param array<string, Parameter> $parameters
     * @param class-string $extractor
     */
    public function __construct(
        private readonly Client $client,
        private readonly string $query,
        private readonly array $parameters,
        private readonly string $extractor,
    ) {}

    /**
     * @param list<array<string, mixed>> $rows
     *
     * @throws SchemaMismatchException
     * @throws TypeMappingException
     */
    public function build(array $rows, Schema $schema, Backend $backend): Rows
    {
        try {
            return new RowsBuilder($schema, $backend)
                ->appendRows($rows)
                ->finish();
        } catch (SchemaMismatchException $e) {
            throw TypeMappingException::forIntegerMapKey([
                $e->cause->column => $schema->get($e->cause->column)->type(),
            ], $rows[$e->rowIndex]) ?? $e;
        }
    }

    /**
     * @throws QueryException
     *
     * @return list<array{name: string, type: string}>
     */
    public function columns(): array
    {
        return $this->columns ??= $this->client->describe($this->query, $this->parameters);
    }

    /**
     * @return list<array{name: string, type: string}> no column for a query that nothing described yet
     */
    public function describedColumns(): array
    {
        return $this->columns ?? [];
    }

    /**
     * @throws QueryException
     */
    public function rows(?int $maximum): Cardinality
    {
        $tables = $this->client->estimate($this->query, $this->parameters);

        if (count($tables) !== 1) {
            return new Cardinality(atMost: $maximum);
        }

        // the rows that the server reads, not the rows of the result
        return new Cardinality(
            atMost: $maximum,
            estimate: $maximum === null ? $tables[0]['rows'] : min($tables[0]['rows'], $maximum),
            relativeError: INF,
        );
    }

    public function maximum(?int $ofExtractor, ?int $ofCriteria): ?int
    {
        return match (true) {
            $ofExtractor !== null && $ofCriteria !== null => min($ofExtractor, $ofCriteria),
            $ofExtractor !== null => $ofExtractor,
            default => $ofCriteria,
        };
    }

    /**
     * @throws QueryException
     * @throws SchemaNotDerivableException
     */
    public function schema(): Schema
    {
        if ($this->refusal !== null) {
            throw $this->refusal;
        }

        if ($this->schema !== null) {
            return $this->schema;
        }

        $converter = new SchemaConverter($this->client->typesMap());
        $definitions = [];

        foreach ($this->columns() as $column) {
            try {
                $definitions[] = $converter->toFlowDefinition(new Column($column['name'], $column['type']));
            } catch (TypeMappingException $refusal) {
                throw $this->refusal = SchemaNotDerivableException::extractor(
                    $this->extractor,
                    sprintf(
                        'column "%s": %s',
                        $column['name'],
                        rtrim(($refusal->getPrevious() ?? $refusal)->getMessage(), '.'),
                    ),
                );
            }
        }

        return $this->schema = new Schema(...$definitions);
    }
}
