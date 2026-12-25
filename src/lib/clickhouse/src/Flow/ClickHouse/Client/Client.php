<?php

declare(strict_types=1);

namespace Flow\ClickHouse\Client;

use Flow\ClickHouse\Client\RowMapper\Context;
use Flow\ClickHouse\Client\Telemetry\ClickHouseTelemetryConfig;
use Flow\ClickHouse\Client\Telemetry\TraceableTransport;
use Flow\ClickHouse\Exception\MappingException;
use Flow\ClickHouse\Exception\NoResultException;
use Flow\ClickHouse\Exception\QueryException;
use Flow\ClickHouse\Exception\SchemaException;
use Flow\ClickHouse\Exception\TooManyRowsException;
use Flow\ClickHouse\Exception\TypeMappingException;
use Flow\ClickHouse\Schema\Catalog;
use Flow\ClickHouse\Schema\ClientCatalogProvider;
use Flow\ClickHouse\Schema\Table;
use Flow\ClickHouse\Schema\TypesMap;
use Flow\ClickHouse\Sql\Identifier;
use Flow\ClickHouse\Sql\OuterLevelSplitter;
use Flow\Types\Exception\InvalidTypeException;
use Generator;
use InvalidArgumentException;

use function array_values;
use function Flow\Types\DSL\type_array;
use function Flow\Types\DSL\type_boolean;
use function Flow\Types\DSL\type_float;
use function Flow\Types\DSL\type_integer;
use function Flow\Types\DSL\type_list;
use function Flow\Types\DSL\type_string;
use function Flow\Types\DSL\type_structure;
use function is_int;
use function is_string;
use function iterator_to_array;
use function json_decode;
use function preg_match;
use function sprintf;
use function str_contains;

use const JSON_THROW_ON_ERROR;

/**
 * @import-type Parameter from Transport
 */
final readonly class Client
{
    /**
     * @param array<string, mixed> $context own data for row mappers
     * @param null|Catalog $catalog for row mappers
     */
    public function __construct(
        private Transport $transport,
        private TypesMap $typesMap = new TypesMap(),
        private array $context = [],
        private ?Catalog $catalog = null,
    ) {}

    /**
     * @throws InvalidTypeException
     */
    private static function boolean(mixed $value): bool
    {
        // a comparison is UInt8 in ClickHouse
        return match ($value) {
            1 => true,
            0 => false,
            default => type_boolean()->assert($value),
        };
    }

    /**
     * @throws InvalidTypeException
     */
    private static function float(mixed $value): float
    {
        // Decimal and large integers arrive as text
        return is_int($value) || (is_string($value) && preg_match('/^-?\d+(\.\d+)?$/D', $value) === 1)
            ? (float) $value
            : type_float()->assert($value);
    }

    /**
     * @throws InvalidTypeException
     */
    private static function integer(mixed $value): int
    {
        // UInt64 and larger integers arrive as text
        if (is_string($value) && (string) (int) $value === $value) {
            return (int) $value;
        }

        if (is_string($value) && preg_match('/^-?[1-9]\d*$/D', $value) === 1) {
            throw new InvalidTypeException(sprintf(
                'The value %s does not fit into an int of PHP. Use fetchScalarString() for UInt64, Int128, Int256 and larger types.',
                $value,
            ));
        }

        return type_integer()->assert($value);
    }

    /**
     * @param array<string, Parameter> $parameters
     *
     * @throws InvalidArgumentException
     * @throws QueryException
     *
     * @return list<array{name: string, type: string}>
     */
    public function describe(string $sql, array $parameters = []): array
    {
        return $this->transport->describe($sql, $parameters);
    }

    /**
     * @param array<string, Parameter> $parameters
     *
     * @throws InvalidArgumentException
     * @throws QueryException
     *
     * @return list<array{database: string, table: string, parts: int, rows: int, marks: int}>
     */
    public function estimate(string $sql, array $parameters = []): array
    {
        return type_list(type_structure([
            'database' => type_string(),
            'table' => type_string(),
            'parts' => type_integer(),
            'rows' => type_integer(),
            'marks' => type_integer(),
        ]))
            ->cast($this->fetchAll('EXPLAIN ESTIMATE ' . $sql, $parameters));
    }

    /**
     * @param array<string, Parameter> $parameters
     *
     * @throws InvalidArgumentException
     * @throws QueryException
     */
    public function execute(string $sql, array $parameters = []): QuerySummary
    {
        if (str_contains($sql, ';') && new OuterLevelSplitter()->hasTextAfterSemicolon($sql)) {
            throw QueryException::moreThanOneStatement($sql);
        }

        return $this->transport->execute($sql, $parameters);
    }

    /**
     * @param array<string, Parameter> $parameters
     *
     * @throws InvalidArgumentException
     * @throws QueryException
     *
     * @return array<array-key, mixed>
     */
    public function explain(string $sql, array $parameters = []): array
    {
        return type_array()->assert(json_decode(
            $this->fetchScalarString('EXPLAIN json = 1, indexes = 1 ' . $sql, $parameters),
            true,
            flags: JSON_THROW_ON_ERROR,
        ));
    }

    /**
     * @param array<string, Parameter> $parameters
     *
     * @throws InvalidArgumentException
     * @throws QueryException
     *
     * @return null|array<string, mixed>
     */
    public function fetch(string $sql, array $parameters = []): ?array
    {
        return $this->firstRow($sql, $parameters)[0];
    }

    /**
     * @param array<string, Parameter> $parameters
     *
     * @throws InvalidArgumentException
     * @throws QueryException
     *
     * @return list<array<string, mixed>>
     */
    public function fetchAll(string $sql, array $parameters = []): array
    {
        return iterator_to_array($this->stream($sql, $parameters), preserve_keys: false);
    }

    /**
     * @template T
     *
     * @param RowMapper<T> $mapper
     * @param array<string, Parameter> $parameters
     *
     * @throws InvalidArgumentException
     * @throws MappingException
     * @throws QueryException
     * @throws TypeMappingException
     *
     * @return list<T>
     */
    public function fetchAllInto(RowMapper $mapper, string $sql, array $parameters = []): array
    {
        return iterator_to_array($this->streamInto($mapper, $sql, $parameters), preserve_keys: false);
    }

    /**
     * @template T
     *
     * @param RowMapper<T> $mapper
     * @param array<string, Parameter> $parameters
     *
     * @throws InvalidArgumentException
     * @throws MappingException
     * @throws QueryException
     * @throws TypeMappingException
     *
     * @return null|T
     */
    public function fetchInto(RowMapper $mapper, string $sql, array $parameters = []): mixed
    {
        [$row, $context] = $this->firstRow($sql, $parameters);

        return $row === null ? null : $mapper->map($row, $context);
    }

    /**
     * @param array<string, Parameter> $parameters
     *
     * @throws InvalidArgumentException
     * @throws QueryException
     * @throws TooManyRowsException
     *
     * @return null|array<string, mixed>
     */
    public function fetchOne(string $sql, array $parameters = []): ?array
    {
        return $this->onlyRow($sql, $parameters)[0];
    }

    /**
     * @template T
     *
     * @param RowMapper<T> $mapper
     * @param array<string, Parameter> $parameters
     *
     * @throws InvalidArgumentException
     * @throws MappingException
     * @throws QueryException
     * @throws TypeMappingException
     * @throws TooManyRowsException
     *
     * @return null|T
     */
    public function fetchOneInto(RowMapper $mapper, string $sql, array $parameters = []): mixed
    {
        [$row, $context] = $this->onlyRow($sql, $parameters);

        return $row === null ? null : $mapper->map($row, $context);
    }

    /**
     * @param array<string, Parameter> $parameters
     *
     * @throws InvalidArgumentException
     * @throws QueryException
     */
    public function fetchScalar(string $sql, array $parameters = []): mixed
    {
        return array_values($this->fetch($sql, $parameters) ?? [])[0] ?? null;
    }

    /**
     * @param array<string, Parameter> $parameters
     *
     * @throws InvalidArgumentException
     * @throws QueryException
     * @throws InvalidTypeException
     */
    public function fetchScalarBool(string $sql, array $parameters = []): bool
    {
        return self::boolean($this->fetchScalar($sql, $parameters));
    }

    /**
     * @param array<string, Parameter> $parameters
     *
     * @throws InvalidArgumentException
     * @throws QueryException
     * @throws InvalidTypeException
     */
    public function fetchScalarFloat(string $sql, array $parameters = []): float
    {
        return self::float($this->fetchScalar($sql, $parameters));
    }

    /**
     * @param array<string, Parameter> $parameters
     *
     * @throws InvalidArgumentException
     * @throws QueryException
     * @throws InvalidTypeException
     */
    public function fetchScalarInt(string $sql, array $parameters = []): int
    {
        return self::integer($this->fetchScalar($sql, $parameters));
    }

    /**
     * @param array<string, Parameter> $parameters
     *
     * @throws InvalidArgumentException
     * @throws QueryException
     * @throws InvalidTypeException
     */
    public function fetchScalarString(string $sql, array $parameters = []): string
    {
        return type_string()->assert($this->fetchScalar($sql, $parameters));
    }

    /**
     * @param array<string, Parameter> $parameters
     *
     * @throws InvalidArgumentException
     * @throws QueryException
     * @throws NoResultException
     * @throws TooManyRowsException
     *
     * @return array<string, mixed>
     */
    public function fetchSingle(string $sql, array $parameters = []): array
    {
        return $this->fetchOne($sql, $parameters) ?? throw new NoResultException($sql);
    }

    /**
     * @template T
     *
     * @param RowMapper<T> $mapper
     * @param array<string, Parameter> $parameters
     *
     * @throws InvalidArgumentException
     * @throws MappingException
     * @throws QueryException
     * @throws TypeMappingException
     * @throws NoResultException
     * @throws TooManyRowsException
     *
     * @return T
     */
    public function fetchSingleInto(RowMapper $mapper, string $sql, array $parameters = []): mixed
    {
        [$row, $context] = $this->onlyRow($sql, $parameters);

        return $mapper->map($row ?? throw new NoResultException($sql), $context);
    }

    /**
     * @param list<string> $columns
     * @param iterable<list<mixed>> $rows
     *
     * @throws InvalidArgumentException
     * @throws QueryException
     */
    public function insert(string $table, array $columns, iterable $rows): QuerySummary
    {
        return $this->transport->insert($table, $columns, $rows);
    }

    /**
     * @throws QueryException for an error of the server, for example a wrong password
     */
    public function isConnected(): bool
    {
        try {
            $this->fetch('SELECT 1');
        } catch (QueryException $e) {
            return $e->getCode() === 0 ? false : throw $e;
        }

        return true;
    }

    public function parameters(): ConnectionParameters
    {
        return $this->transport->parameters();
    }

    /**
     * @param array<string, Parameter> $parameters
     *
     * @throws InvalidArgumentException
     * @throws QueryException
     *
     * @return Generator<int, array<string, mixed>>
     */
    public function stream(string $sql, array $parameters = []): Generator
    {
        return $this->transport->stream($sql, $parameters)->rows;
    }

    /**
     * @template T
     *
     * @param RowMapper<T> $mapper
     * @param array<string, Parameter> $parameters
     *
     * @throws InvalidArgumentException
     * @throws MappingException
     * @throws QueryException
     * @throws TypeMappingException
     *
     * @return Generator<int, T>
     */
    public function streamInto(RowMapper $mapper, string $sql, array $parameters = []): Generator
    {
        $result = $this->transport->stream($sql, $parameters);
        $context = $this->contextOf($result, $sql, $parameters);

        return (static function () use ($mapper, $result, $context): Generator {
            foreach ($result->rows as $row) {
                yield $mapper->map($row, $context);
            }
        })();
    }

    /**
     * @param string $table "table" or "database.table"
     *
     * @throws InvalidArgumentException
     * @throws QueryException
     * @throws SchemaException when the table does not exist or has a part that a Table cannot hold
     */
    public function table(string $table): Table
    {
        $name = Identifier::databaseAndTable($table, $this->parameters()->database());

        return new ClientCatalogProvider($this)->table($name['database'], $name['table']);
    }

    public function transport(): Transport
    {
        return $this->transport;
    }

    public function typesMap(): TypesMap
    {
        return $this->typesMap;
    }

    public function withTelemetry(ClickHouseTelemetryConfig $config): self
    {
        return $this->withTransport(new TraceableTransport($this->transport, $config));
    }

    public function withTransport(Transport $transport): self
    {
        return new self($transport, $this->typesMap, $this->context, $this->catalog);
    }

    /**
     * @param array<string, Parameter> $parameters
     */
    private function contextOf(Result $result, string $sql, array $parameters): Context
    {
        return new Context($this, $sql, $parameters, $result->columns, $this->typesMap, $this->context, $this->catalog);
    }

    /**
     * @param array<string, Parameter> $parameters
     *
     * @throws InvalidArgumentException
     * @throws QueryException
     *
     * @return array{null|array<string, mixed>, Context}
     */
    private function firstRow(string $sql, array $parameters): array
    {
        $result = $this->transport->stream($sql, $parameters);
        $context = $this->contextOf($result, $sql, $parameters);

        foreach ($result->rows as $row) {
            return [$row, $context];
        }

        return [null, $context];
    }

    /**
     * @param array<string, Parameter> $parameters
     *
     * @throws InvalidArgumentException
     * @throws QueryException
     * @throws TooManyRowsException
     *
     * @return array{null|array<string, mixed>, Context}
     */
    private function onlyRow(string $sql, array $parameters): array
    {
        $result = $this->transport->stream($sql, $parameters);
        $only = null;

        foreach ($result->rows as $row) {
            if ($only !== null) {
                throw new TooManyRowsException($sql);
            }

            $only = $row;
        }

        return [$only, $this->contextOf($result, $sql, $parameters)];
    }
}
