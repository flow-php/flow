<?php

declare(strict_types=1);

namespace Flow\ETL\Adapter\ClickHouse\IO\Loader;

use BackedEnum;
use DateTimeImmutable;
use Flow\ClickHouse\Client\Client;
use Flow\ClickHouse\Exception\QueryException;
use Flow\ClickHouse\Sql\Identifier;
use Flow\ClickHouse\Sql\StringLiteral;
use Flow\ETL\Adapter\ClickHouse\IO\Loader\LoaderOptions\DeleteOptions;
use Flow\ETL\Adapter\ClickHouse\IO\Loader\LoaderOptions\UpdateOptions;
use Flow\ETL\Foundation\Describe\Description;
use Flow\ETL\Foundation\Describe\Rebuild;
use Flow\ETL\Foundation\Exception\InvalidArgumentException;
use Flow\ETL\Foundation\Exception\RuntimeException;
use Flow\ETL\IO\Loader\Datastore\DatastoreLoader;
use Flow\ETL\Values\Column\Backend;
use Flow\ETL\Values\Column\Elements;
use Flow\ETL\Values\Column\TextValues;
use Flow\ETL\Values\Rows;
use Flow\Types\Type;
use Flow\Types\Type\Logical\DateTimeType;
use Flow\Types\Type\Logical\JsonType;
use Flow\Types\Type\Logical\ListType;
use Flow\Types\Type\Logical\MapType;
use Flow\Types\Type\Logical\StructureType;
use Flow\Types\Type\Logical\TimeType;
use Flow\Types\Type\Native\EnumType;
use Flow\Types\Type\Native\FloatType;
use Generator;
use SensitiveParameter;

use function abs;
use function array_diff;
use function array_map;
use function array_values;
use function constant;
use function count;
use function Flow\Types\DSL\type_array;
use function Flow\Types\DSL\type_bare;
use function Flow\Types\DSL\type_datetime;
use function Flow\Types\DSL\type_string;
use function get_object_vars;
use function implode;
use function in_array;
use function intdiv;
use function is_a;
use function is_object;
use function preg_match;
use function rtrim;
use function sprintf;
use function str_contains;

final class ClickHouseLoader implements DatastoreLoader
{
    /** 0001-01-01 00:00:00 UTC */
    private const int FIRST_INSTANT = -62_135_596_800_000_000;

    /** 9999-12-31 23:59:59.999999 UTC */
    private const int LAST_INSTANT = 253_402_300_799_999_999;

    private const string PARAMETER = 'column_';

    private ?DeleteOptions $deleteOptions = null;

    private readonly Elements $elements;

    private Operation $operation = Operation::INSERT;

    /** @var null|array<string, string> ClickHouse types by column */
    private ?array $targetTypes = null;

    private readonly TextValues $text;

    private ?UpdateOptions $updateOptions = null;

    public function __construct(
        private readonly Client $client,
        private readonly string $table,
    ) {
        $this->elements = new Elements();
        $this->text = new TextValues('Y-m-d\TH:i:s.uP');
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

    /**
     * @throws InvalidArgumentException
     * @throws \InvalidArgumentException
     * @throws QueryException
     * @throws RuntimeException
     */
    public function load(Rows $rows, Backend $backend): void
    {
        $this->refuseUnreadOptions();

        if ($rows->count() === 0) {
            return;
        }

        match ($this->operation) {
            Operation::DELETE => $this->deleteRows($rows),
            Operation::INSERT => $this->insertRows($rows),
            Operation::LIGHTWEIGHT_UPDATE, Operation::UPDATE => $this->updateRows($rows),
        };
    }

    public function withDeleteOptions(DeleteOptions $options): self
    {
        $this->deleteOptions = $options;

        return $this;
    }

    public function withOperation(Operation $operation): self
    {
        $this->operation = $operation;

        return $this;
    }

    public function withUpdateOptions(UpdateOptions $options): self
    {
        $this->updateOptions = $options;

        return $this;
    }

    /**
     * @throws InvalidArgumentException
     *
     * @return list<list<mixed>>
     */
    private function columns(Rows $rows): array
    {
        $columns = [];

        foreach ($rows->schema()->definitions() as $definition) {
            $name = $definition->name();
            $type = $definition->type();
            $physicals = $rows->column($name)->physicals();
            // JSON has no NaN and no Inf, and a float column reads them from a text
            $columns[] = type_bare($type) instanceof FloatType
                ? $this->text->texts($type, $physicals)
                : $this->values($name, $type, $physicals);
        }

        return $columns;
    }

    /**
     * @param list<?int> $instants
     *
     * @throws InvalidArgumentException
     *
     * @return list<?string>
     */
    private function dateTimes(string $column, array $instants): array
    {
        // in UTC, because the text of an old zone loses the seconds of its offset
        $utc = type_datetime();

        foreach ($instants as $instant) {
            if ($instant !== null && ($instant < self::FIRST_INSTANT || $instant > self::LAST_INSTANT)) {
                throw new InvalidArgumentException(sprintf(
                    'Column "%s" for ClickHouse table "%s" has the date %s UTC, and ClickHouse reads only the years 1 to 9999.',
                    $column,
                    $this->table,
                    (string) $this->text->dateTimes($utc, [$instant], 'Y-m-d H:i:s')[0],
                ));
            }
        }

        return $this->text->texts($utc, $instants);
    }

    /**
     * @throws InvalidArgumentException
     * @throws \InvalidArgumentException
     * @throws QueryException
     * @throws RuntimeException
     */
    private function deleteRows(Rows $rows): void
    {
        $options = $this->deleteOptions ?? throw new RuntimeException(
            "DeleteOptions must be set for DELETE operation. Call ->withDeleteOptions(clickhouse_delete_options(['id'])).",
        );
        $keyColumns = $this->keyColumns($rows, $options->primaryKeys);
        $types = $this->types($keyColumns);
        [$key, $keyValues] = $this->keyExpressions($keyColumns, $this->placeholders($types));

        $this->execute(
            sprintf('DELETE FROM %s WHERE %s IN %s', Identifier::table($this->table), $key, $keyValues),
            KeyBatches::for($this->client->parameters())->of($types, $this->parameters($rows, $keyColumns), []),
        );
    }

    /**
     * @param list<array<string, list<mixed>>> $batches
     *
     * @throws \InvalidArgumentException
     * @throws RuntimeException
     */
    private function execute(string $sql, array $batches): void
    {
        foreach ($batches as $applied => $batch) {
            $parameters = [];

            foreach (array_values($batch) as $position => $values) {
                $parameters[self::PARAMETER . $position] = $values;
            }

            try {
                $this->client->execute($sql, $parameters);
            } catch (QueryException $e) {
                $explained = $this->explained($e);

                throw count($batches) === 1
                    ? $explained
                    : new RuntimeException(
                        sprintf(
                            'Applied statements of this load on ClickHouse table "%s": %d of %d. %s%s',
                            $this->table,
                            $applied,
                            count($batches),
                            // a mutation that did not finish must be stopped first
                            $e->getCode() === 341 ? '' : 'An update and a delete by key are safe to run again. ',
                            $explained->getMessage(),
                        ),
                        $e->getCode(),
                        $e,
                    );
            }
        }
    }

    private function explained(QueryException $e): RuntimeException
    {
        $server = rtrim((string) $e->serverMessage, '. ');
        $column = [];

        if ($e->getCode() === 420 && preg_match('/key column `(.+?)`/', $server, $column) === 1) {
            return new RuntimeException(
                sprintf(
                    'Cannot update column "%s" of ClickHouse table "%s": it is part of the sorting or partition key (code 420). Delete the rows by key and insert them again.',
                    $column[1],
                    $this->table,
                ),
                420,
                $e,
            );
        }

        if ($e->getCode() === 48 && str_contains($server, 'enable_block_number_column')) {
            return new RuntimeException(
                sprintf(
                    'A lightweight update needs a table with the settings enable_block_number_column = 1 and enable_block_offset_column = 1 (code 48). Create "%s" with them, or use Operation::UPDATE.',
                    $this->table,
                ),
                48,
                $e,
            );
        }

        if ($e->getCode() !== 341) {
            return new RuntimeException($e->getMessage(), $e->getCode(), $e);
        }

        $name = Identifier::databaseAndTable($this->table, $this->client->parameters()->database());

        return new RuntimeException(
            sprintf(
                'A mutation on ClickHouse table "%s" did not finish (code 341): %s. Rows in other parts can already be changed, and every later statement on the table fails until the failed mutation is stopped. It is the oldest row of the table in system.mutations with is_done = 0. Stop it with KILL MUTATION WHERE database = %s AND table = %s AND mutation_id = \'<id>\'. The statements that waited behind it then finish on their own, so read system.mutations again before you run anything a second time.',
                $this->table,
                QueryException::shorten($server, QueryException::SERVER_MESSAGE_LENGTH),
                StringLiteral::of($name['database']),
                StringLiteral::of($name['table']),
            ),
            341,
            $e,
        );
    }

    /**
     * @throws \InvalidArgumentException
     * @throws QueryException
     */
    private function insertRows(Rows $rows): void
    {
        $this->client->insert(
            $this->table,
            $rows->schema()->names(),
            $this->rows($this->columns($rows), $rows->count()),
        );
    }

    /**
     * @param Type<mixed> $type
     */
    private function isSentAsStored(Type $type): bool
    {
        $bare = type_bare($type);

        return match (true) {
            $bare instanceof ListType => $this->isSentAsStored($bare->element()),
            $bare instanceof TimeType => false,
            $bare instanceof EnumType => !is_a($bare->class, BackedEnum::class, true),
            default => $this->text->keepsPhysical($bare),
        };
    }

    /**
     * @param list<string> $keys
     *
     * @throws InvalidArgumentException
     *
     * @return list<string>
     */
    private function keyColumns(Rows $rows, array $keys): array
    {
        $columns = $rows->schema()->names();

        foreach ($keys as $key) {
            if (!in_array($key, $columns, true)) {
                throw new InvalidArgumentException(sprintf(
                    'Key column "%s" is not in the rows. The rows have: %s.',
                    $key,
                    implode(', ', $columns),
                ));
            }
        }

        return $keys;
    }

    /**
     * @param list<string> $keys
     * @param array<string, string> $placeholders
     *
     * @throws \InvalidArgumentException
     *
     * @return array{string, string} the key of a row in the table, and the keys of the batch
     */
    private function keyExpressions(array $keys, array $placeholders): array
    {
        $names = [];
        $values = [];

        foreach ($keys as $key) {
            $names[] = Identifier::column($key, $this->table);
            $values[] = $placeholders[$key];
        }

        return (
            count($keys) === 1
                ? [$names[0], $values[0]]
                : ['(' . implode(', ', $names) . ')', 'arrayZip(' . implode(', ', $values) . ')']
        );
    }

    /**
     * @param Type<mixed> $type
     */
    private function parameter(Type $type, mixed $value): mixed
    {
        if ($value === null) {
            return null;
        }

        $bare = type_bare($type);

        if ($bare instanceof DateTimeType) {
            return new DateTimeImmutable(type_string()->assert($value));
        }

        if (!$bare instanceof ListType && !$bare instanceof MapType && !$bare instanceof StructureType) {
            return $value;
        }

        $items = type_array()->assert(is_object($value) ? get_object_vars($value) : $value);

        if ($bare instanceof StructureType) {
            foreach ($bare->elements() as $element) {
                $items[$element->name] = $this->parameter($element->type, $items[$element->name]);
            }

            return $items;
        }

        $itemType = $bare instanceof ListType ? $bare->element() : $bare->value();

        return array_map(fn(mixed $item): mixed => $this->parameter($itemType, $item), $items);
    }

    /**
     * @param list<string> $columns
     *
     * @throws InvalidArgumentException
     *
     * @return array<string, list<mixed>>
     */
    private function parameters(Rows $rows, array $columns): array
    {
        $parameters = [];

        foreach ($columns as $column) {
            $type = $rows->schema()->get($column)->type();
            $values = $this->values($column, $type, $rows->column($column)->physicals());
            $parameters[$column] = $this->isSentAsStored($type)
                ? $values
                : array_map(fn(mixed $value): mixed => $this->parameter($type, $value), $values);
        }

        return $parameters;
    }

    /**
     * @param array<string, string> $types
     *
     * @return array<string, string>
     */
    private function placeholders(array $types): array
    {
        $placeholders = [];
        $position = 0;

        foreach ($types as $column => $type) {
            $placeholders[$column] = sprintf('{%s%d:Array(%s)}', self::PARAMETER, $position++, $type);
        }

        return $placeholders;
    }

    /**
     * @throws RuntimeException
     */
    private function refuseUnreadOptions(): void
    {
        if (
            $this->updateOptions !== null
            && $this->operation !== Operation::UPDATE
            && $this->operation !== Operation::LIGHTWEIGHT_UPDATE
        ) {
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

    /**
     * @param list<list<mixed>> $columns
     *
     * @return Generator<int, list<mixed>>
     */
    private function rows(array $columns, int $count): Generator
    {
        for ($i = 0; $i < $count; $i++) {
            $row = [];

            foreach ($columns as $column) {
                $row[] = $column[$i];
            }

            yield $row;
        }
    }

    /**
     * @param list<?int> $times microseconds
     *
     * @return list<?string>
     */
    private function times(array $times): array
    {
        $texts = [];

        foreach ($times as $time) {
            if ($time === null) {
                $texts[] = null;

                continue;
            }

            $seconds = intdiv(abs($time), 1_000_000);
            $microseconds = abs($time) % 1_000_000;
            $text = sprintf(
                '%s%02d:%02d:%02d',
                $time < 0 ? '-' : '',
                intdiv($seconds, 3600),
                intdiv($seconds, 60) % 60,
                $seconds % 60,
            );
            // a Time column refuses every fraction, also a zero
            $texts[] = $microseconds === 0 ? $text : $text . sprintf('.%06d', $microseconds);
        }

        return $texts;
    }

    /**
     * @param list<string> $columns
     *
     * @throws \InvalidArgumentException
     * @throws QueryException
     *
     * @return array<string, string> ClickHouse types by column, in the order of the columns
     */
    private function types(array $columns): array
    {
        if ($this->targetTypes === null) {
            $targetTypes = [];

            foreach ($this->client->fetchAll('DESCRIBE TABLE ' . Identifier::table($this->table)) as $row) {
                $targetTypes[type_string()->assert($row['name'])] = type_string()->assert($row['type']);
            }

            $this->targetTypes = $targetTypes;
        }

        $types = [];

        foreach ($columns as $column) {
            $types[$column] = $this->targetTypes[$column] ?? throw new InvalidArgumentException(sprintf(
                'Column "%s" is not in ClickHouse table "%s".',
                $column,
                $this->table,
            ));
        }

        return $types;
    }

    /**
     * @throws InvalidArgumentException
     * @throws \InvalidArgumentException
     * @throws QueryException
     * @throws RuntimeException
     */
    private function updateRows(Rows $rows): void
    {
        $options = $this->updateOptions ?? throw new RuntimeException(
            "UpdateOptions must be set for UPDATE and LIGHTWEIGHT_UPDATE operations. Call ->withUpdateOptions(clickhouse_update_options(['id'])).",
        );
        $keyColumns = $this->keyColumns($rows, $options->primaryKeys);
        $valueColumns = array_values(array_diff($rows->schema()->names(), $keyColumns));

        if ($valueColumns === []) {
            throw new InvalidArgumentException(sprintf(
                'The rows for ClickHouse table "%s" have only the key columns: %s. An update needs a column that is not a key.',
                $this->table,
                implode(', ', $keyColumns),
            ));
        }

        $types = $this->types([...$keyColumns, ...$valueColumns]);
        $placeholders = $this->placeholders($types);
        [$key, $keyValues] = $this->keyExpressions($keyColumns, $placeholders);
        $assignments = [];

        foreach ($valueColumns as $column) {
            $assignments[] = sprintf(
                '%s = arrayElement(%s, indexOf(%s, %s))',
                Identifier::column($column, $this->table),
                $placeholders[$column],
                $keyValues,
                $key,
            );
        }

        $this->execute(
            sprintf(
                $this->operation === Operation::UPDATE
                    ? 'ALTER TABLE %s UPDATE %s WHERE %s IN %s SETTINGS mutations_sync = 2'
                    : 'UPDATE %s SET %s WHERE %s IN %s',
                Identifier::table($this->table),
                implode(', ', $assignments),
                $key,
                $keyValues,
            ),
            KeyBatches::for($this->client->parameters())->of(
                $types,
                $this->parameters($rows, $keyColumns),
                $this->parameters($rows, $valueColumns),
            ),
        );
    }

    /**
     * @param Type<mixed> $type
     * @param list<mixed> $physicals
     *
     * @throws InvalidArgumentException
     *
     * @return list<mixed>
     */
    private function values(string $column, Type $type, array $physicals): array
    {
        if ($this->isSentAsStored($type)) {
            return $physicals;
        }

        $bare = type_bare($type);

        if ($bare instanceof DateTimeType) {
            /** @var list<?int> $physicals */
            return $this->dateTimes($column, $physicals);
        }

        if ($bare instanceof TimeType) {
            /** @var list<?int> $physicals */
            return $this->times($physicals);
        }

        if ($bare instanceof EnumType) {
            $values = [];

            /** @var ?string $name */
            foreach ($physicals as $name) {
                // @mago-ignore analysis:mixed-assignment
                $case = $name === null ? null : constant($bare->class . '::' . $name);
                $values[] = $case instanceof BackedEnum ? $case->value : null;
            }

            return $values;
        }

        if ($bare instanceof JsonType) {
            return $this->text->texts($bare, $physicals);
        }

        if (!$bare instanceof ListType && !$bare instanceof MapType && !$bare instanceof StructureType) {
            return $this->text->of($bare, $physicals);
        }

        /** @var list<?array<array-key, mixed>> $containers */
        $containers = $physicals;

        if ($bare instanceof StructureType) {
            foreach ($bare->elements() as $element) {
                if (!$this->isSentAsStored($element->type)) {
                    $containers = $this->elements->withField(
                        $containers,
                        $element->name,
                        $this->values($column, $element->type, $this->elements->field($containers, $element->name)),
                    );
                }
            }
        } else {
            $item = $bare instanceof ListType ? $bare->element() : $bare->value();

            if (!$this->isSentAsStored($item)) {
                $containers = $this->elements->shape(
                    $this->values($column, $item, $this->elements->flatten($containers)),
                    $containers,
                );
            }
        }

        if ($bare instanceof ListType) {
            return $containers;
        }

        $objects = [];

        // JSON writes an array with the keys 0, 1, 2 and an empty array as a list, and ClickHouse needs an object
        foreach ($containers as $container) {
            $objects[] = $container === null ? null : (object) $container;
        }

        return $objects;
    }
}
