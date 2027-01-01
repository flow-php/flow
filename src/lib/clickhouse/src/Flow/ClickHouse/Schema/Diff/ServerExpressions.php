<?php

declare(strict_types=1);

namespace Flow\ClickHouse\Schema\Diff;

use Closure;
use Flow\ClickHouse\Client\Client;
use Flow\ClickHouse\Exception\QueryException;
use Flow\ClickHouse\Exception\SchemaException;
use Flow\ClickHouse\Schema\ClientCatalogProvider;
use Flow\ClickHouse\Schema\Column;
use Flow\ClickHouse\Schema\MaterializedView;
use Flow\ClickHouse\Schema\SqlFunction;
use Flow\ClickHouse\Schema\Table;
use Flow\ClickHouse\Schema\TableOptions;
use Flow\ClickHouse\Schema\View;
use Flow\ClickHouse\Sql\StringLiteral;
use InvalidArgumentException;
use Throwable;

use function array_key_exists;
use function array_map;
use function array_values;
use function bin2hex;
use function in_array;
use function preg_replace;
use function preg_replace_callback;
use function random_bytes;
use function strtr;

final readonly class ServerExpressions
{
    private const int ACCESS_DENIED = 497;

    private const int UNKNOWN_DATABASE = 81;

    private const int UNKNOWN_FUNCTION = 46;

    private const int UNKNOWN_IDENTIFIER = 47;

    private const array UNKNOWN_NAME = [
        self::UNKNOWN_FUNCTION,
        self::UNKNOWN_IDENTIFIER,
        self::UNKNOWN_TABLE,
        self::UNKNOWN_DATABASE,
    ];

    private const int UNKNOWN_TABLE = 60;

    private ClientCatalogProvider $provider;

    public function __construct(
        private Client $client,
    ) {
        $this->provider = new ClientCatalogProvider($client);
    }

    /**
     * @throws InvalidArgumentException
     * @throws QueryException
     * @throws SchemaException
     */
    public function isEqualFunction(SqlFunction $source, SqlFunction $target): bool
    {
        try {
            return $this->functionText($source) === $this->functionText($target);
        } catch (QueryException $e) {
            throw $e->getCode() === self::ACCESS_DENIED
                ? SchemaException::cannotCompare('function', $source->name, $this->client->parameters()->user(), $e)
                : $e;
        }
    }

    /**
     * @param View $source with its database
     * @param View $target with its database
     *
     * @throws InvalidArgumentException
     * @throws QueryException
     * @throws SchemaException
     */
    public function isEqualView(View $source, View $target): bool
    {
        $database = $source->database ?? '';

        try {
            $text = $this->viewText($database, $source);
        } catch (QueryException $e) {
            throw match ($e->getCode()) {
                0 => $e,
                self::ACCESS_DENIED => SchemaException::cannotCompare(
                    'view',
                    $database . '.' . $source->name,
                    $this->client->parameters()->user(),
                    $e,
                ),
                default => SchemaException::viewIsBroken($database, $source->name, $e),
            };
        }

        try {
            return $text === $this->viewText($database, $target);
        } catch (QueryException $e) {
            // the source text works, so the target uses a name that the source does not use
            return in_array($e->getCode(), self::UNKNOWN_NAME, true) ? false : throw $e;
        }
    }

    /**
     * @throws InvalidArgumentException
     * @throws QueryException
     * @throws SchemaException
     */
    public function writtenTable(string $database, Table $table): Table
    {
        $options = $table->options;
        $isMergeTree = $options->isMergeTree();
        $temporary = new Table(
            $this->newName(),
            $table->columns,
            $isMergeTree
                ? $options->withEngine($this->withoutReplica($options->engine))
                : new TableOptions(engine: 'Memory'),
            $database,
        );

        try {
            $written = $this->through(
                $temporary->toSql(),
                $temporary->toDropSqlIfExists(),
                fn(): MaterializedView|Table|View => $this->read($database, $temporary->name),
                [$temporary->name => $table->name],
            );
        } catch (QueryException $e) {
            throw $e->getCode() === self::ACCESS_DENIED
                ? SchemaException::cannotCompare(
                    'table',
                    $database . '.' . $table->name,
                    $this->client->parameters()->user(),
                    $e,
                )
                : $e;
        }

        if (!$written instanceof Table) {
            throw SchemaException::view($database, $table->name);
        }

        return new Table(
            $table->name,
            $written->columns,
            match (true) {
                // the temporary table has the engine Memory, or no replica
                !$isMergeTree => $options->withEngine($this->withConnectionDatabase($options->engine)),
                $options->isReplicated() => $written->options->withEngine($options->engine),
                default => $written->options,
            },
            $database,
        );
    }

    /**
     * @param Table $source as the server writes it
     *
     * @throws InvalidArgumentException
     * @throws QueryException
     * @throws SchemaException
     */
    public function writtenTarget(string $database, Table $source, Table $target): Table
    {
        try {
            return $this->writtenTable($database, $target);
        } catch (QueryException $e) {
            if ($e->getCode() !== self::UNKNOWN_FUNCTION) {
                throw $e;
            }
        }

        // a new default can use a function that the same diff adds, so only the other parts go to the server
        $defaults = [];
        $columns = [];

        foreach ($target->columns as $column) {
            $isNew =
                $column->defaultExpression !== null
                && (
                    !$source->hasColumn($column->name)
                    || $source->column($column->name)->defaultExpression !== $column->defaultExpression
                );

            if ($isNew) {
                $defaults['+' . $column->name] = $column;
            }

            $columns[] = $isNew ? $column->withDefault(null, null) : $column;
        }

        $written = $this->writtenTable($database, new Table($target->name, $columns, $target->options, $database));

        return new Table(
            $target->name,
            array_map(static fn(Column $column): Column => array_key_exists('+' . $column->name, $defaults)
                ? $column->withDefault(
                    $defaults['+' . $column->name]->defaultKind,
                    $defaults['+' . $column->name]->defaultExpression,
                )
                : $column, $written->columns),
            $written->options,
            $database,
        );
    }

    /**
     * @throws InvalidArgumentException
     * @throws QueryException
     * @throws SchemaException
     */
    private function functionText(SqlFunction $function): string
    {
        $temporary = new SqlFunction($this->newName(), $function->expression);

        return $this->through(
            $temporary->toSql(),
            $temporary->toDropSqlIfExists(),
            fn(): string => $this->provider->function($temporary->name)->expression,
            [$temporary->name => $function->name],
        );
    }

    private function newName(): string
    {
        return 'flow_diff_' . bin2hex(random_bytes(8));
    }

    /**
     * @throws InvalidArgumentException
     * @throws QueryException
     * @throws SchemaException
     */
    private function read(string $database, string $name): MaterializedView|Table|View
    {
        $object = array_values($this->provider->read($database, $name))[0] ?? throw SchemaException::tableNotFound(
            $database,
            $name,
        );

        return $object instanceof SchemaException ? throw $object : $object;
    }

    /**
     * @template T
     *
     * @param Closure(): T $read
     * @param array<string, string> $names the name of the developer by the temporary name
     *
     * @throws QueryException
     * @throws SchemaException
     *
     * @return T
     */
    private function through(string $create, string $drop, Closure $read, array $names): mixed
    {
        try {
            $this->client->execute($create);
            $result = $read();
        } catch (Throwable $first) {
            try {
                $this->client->execute($drop);
            } catch (QueryException) {
                // the first error says more
            }

            throw $first instanceof SchemaException
                ? new SchemaException(strtr($first->getMessage(), $names), previous: $first)
                : $first;
        }

        $this->client->execute($drop);

        return $result;
    }

    /**
     * @throws InvalidArgumentException
     * @throws QueryException
     * @throws SchemaException
     */
    private function viewText(string $database, View $view): string
    {
        $temporary = new View($this->newName(), $view->definition, $database);
        $written = $this->through(
            $temporary->toSql(),
            $temporary->toDropSqlIfExists(),
            fn(): MaterializedView|Table|View => $this->read($database, $temporary->name),
            [$temporary->name => $view->name],
        );

        return $written instanceof View ? $written->definition : throw SchemaException::view($database, $view->name);
    }

    /**
     * The server stores "Merge(currentDatabase(), '^x')" with the database of the connection, also for a table of another database.
     */
    private function withConnectionDatabase(string $engine): string
    {
        $function = '(?:currentDatabase|current_database|database)\s*\(\s*\)';

        return (string) preg_replace_callback(
            [
                "/^((?:Merge|Buffer)\s*\(\s*)(?:''|" . $function . ')(?=\s*,)/i',
                // an empty name stays in Distributed
                "/^(Distributed\s*\(\s*(?:'(?:\\\\.|[^'\\\\])*'|`[^`]*`|\w+)\s*,\s*)" . $function . '(?=\s*,)/i',
            ],
            fn(array $matches): string => (
                ($matches[1] ?? '') . StringLiteral::of($this->client->parameters()->database())
            ),
            $engine,
        );
    }

    private function withoutReplica(string $engine): string
    {
        return (string) preg_replace(
            [
                "/^(Replicated\w*)\(\s*'(?:\\\\.|[^'\\\\])*'\s*,\s*'(?:\\\\.|[^'\\\\])*'\s*(?:,\s*|(?=\)))/s",
                '/^Replicated/',
            ],
            ['$1(', ''],
            $engine,
        );
    }
}
