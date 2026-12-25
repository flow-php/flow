<?php

declare(strict_types=1);

namespace Flow\ClickHouse\Schema;

use Flow\ClickHouse\Client\Client;
use Flow\ClickHouse\Exception\QueryException;
use Flow\ClickHouse\Exception\SchemaException;
use Flow\ClickHouse\Schema\Exclusion\ExclusionPolicy;
use Flow\ClickHouse\Schema\Exclusion\SchemaObject;
use Flow\ClickHouse\Schema\Exclusion\SchemaObjectType;
use Flow\ClickHouse\Sql\Identifier;
use Flow\ClickHouse\Sql\OuterLevelSplitter;
use Flow\ClickHouse\Sql\StringLiteral;
use InvalidArgumentException;

use function array_column;
use function array_diff_assoc;
use function array_key_exists;
use function count;
use function explode;
use function Flow\Types\DSL\type_integer;
use function Flow\Types\DSL\type_list;
use function Flow\Types\DSL\type_string;
use function Flow\Types\DSL\type_structure;
use function implode;
use function in_array;
use function preg_match;
use function preg_replace;
use function preg_replace_callback;
use function sprintf;
use function str_contains;
use function str_ends_with;
use function str_replace;
use function str_starts_with;
use function stripos;
use function strlen;
use function strrpos;
use function strtok;
use function substr;

/**
 * @type TableRow = array{name: string, engine: string, engine_full: string, create_table_query: string, sorting_key: string, primary_key: string, partition_key: string, sampling_key: string, comment: string, as_select: string, target_database: string, target_table: string}
 * @type ColumnRow = array{table: string, name: string, type: string, position: int, default_kind: string, default_expression: string, comment: string, compression_codec: string}
 */
final readonly class ClientCatalogProvider implements CatalogProvider
{
    public const string COMPARATOR_NAME_PATTERN = '^flow_diff_[0-9a-f]{16}$';

    private const string CHECKS = 'SELECT table, name, type, expression FROM system.constraints WHERE database = {database:String}%s';

    private const string COLUMNS = 'SELECT table, name, type, position, default_kind, default_expression, comment, compression_codec FROM system.columns WHERE database = {database:String}%s ORDER BY table, position';

    private const string DATABASES = 'SELECT name FROM system.databases ORDER BY name';

    private const string FUNCTIONS = "SELECT name, create_query FROM system.functions WHERE origin = 'SQLUserDefined'%s ORDER BY name";

    private const string GRANULARITY = "SELECT name, value FROM system.merge_tree_settings WHERE name = 'index_granularity'";

    private const string INDEXES = 'SELECT table, name, type_full, expr, granularity FROM system.data_skipping_indices WHERE database = {database:String}%s';

    private const string PROJECTIONS = 'SELECT table, name, query FROM system.projections WHERE database = {database:String}%s';

    // a column named TTL or SETTINGS has backticks in engine_full only with the first of the two settings
    private const string TABLES = <<<'SQL'
        SELECT t.name AS name, t.engine AS engine, e.engine_full AS engine_full, t.create_table_query AS create_table_query, t.sorting_key AS sorting_key, t.primary_key AS primary_key, t.partition_key AS partition_key, t.sampling_key AS sampling_key, t.comment AS comment, t.as_select AS as_select, t.target_database AS target_database, t.target_table AS target_table
        FROM system.tables AS t INNER JOIN (
            SELECT database, name, engine_full FROM system.tables WHERE database = {database:String}%1$s
            SETTINGS show_create_query_identifier_quoting_rule = 'always', print_pretty_type_names = 0
        ) AS e ON t.database = e.database AND t.name = e.name
        WHERE t.database = {database:String}%1$s
        ORDER BY name
        SQL;

    private OuterLevelSplitter $splitter;

    /**
     * @param null|list<string> $databases null: the database of the connection
     */
    public function __construct(
        private Client $client,
        private ?array $databases = null,
        private ?ExclusionPolicy $exclusionPolicy = null,
    ) {
        $this->splitter = new OuterLevelSplitter();
    }

    /**
     * @throws InvalidArgumentException
     * @throws QueryException
     * @throws SchemaException
     */
    public function function(string $name): SqlFunction
    {
        $functions = type_list(type_structure(['name' => type_string(), 'create_query' => type_string()]))
            ->cast($this->client->fetchAll(sprintf(self::FUNCTIONS, ' AND name = {name:String}'), ['name' => $name]));

        return $functions === []
            ? throw SchemaException::functionNotFound($name)
            : $this->sqlFunction($name, $functions[0]['create_query']);
    }

    /**
     * @throws InvalidArgumentException
     * @throws QueryException
     */
    public function get(): Catalog
    {
        $names = $this->databases ?? [$this->client->parameters()->database()];
        $databases = [];
        $functions = [];
        $unmanaged = [];

        foreach (type_list(type_structure(['name' => type_string()]))
            ->cast($this->client->fetchAll(self::DATABASES)) as ['name' => $database]) {
            if (!in_array($database, $names, true)) {
                continue;
            }

            $tables = [];
            $views = [];
            $materializedViews = [];

            foreach ($this->read($database) as $name => $object) {
                if ($object instanceof Table) {
                    $tables[] = $object;
                } elseif ($object instanceof View) {
                    $views[] = $object;
                } elseif ($object instanceof MaterializedView) {
                    $materializedViews[] = $object;
                } else {
                    $unmanaged[] = $database . '.' . $name;
                }
            }

            $databases[] = new Database($database, $tables, $views, $materializedViews);
        }

        foreach (type_list(type_structure(['name' => type_string(), 'create_query' => type_string()]))
            ->cast($this->client->fetchAll(sprintf(self::FUNCTIONS, ''))) as [
            'name' => $name,
            'create_query' => $query,
        ]) {
            if ($this->isExcluded(new SchemaObject(SchemaObjectType::FUNCTION, $name))) {
                continue;
            }

            try {
                $functions[] = $this->sqlFunction($name, $query);
            } catch (SchemaException) {
                $unmanaged[] = $name;
            }
        }

        return new Catalog($databases, $functions, $unmanaged);
    }

    /**
     * @param null|string $table null: every object of the database that is not excluded
     *
     * @throws InvalidArgumentException
     * @throws QueryException
     *
     * @return array<string, MaterializedView|SchemaException|Table|View> by name, an exception for an object that the catalog cannot describe
     */
    public function read(string $database, ?string $table = null): array
    {
        $parameters = $table === null ? ['database' => $database] : ['database' => $database, 'table' => $table];
        $tables = type_list(type_structure([
            'name' => type_string(),
            'engine' => type_string(),
            'engine_full' => type_string(),
            'create_table_query' => type_string(),
            'sorting_key' => type_string(),
            'primary_key' => type_string(),
            'partition_key' => type_string(),
            'sampling_key' => type_string(),
            'comment' => type_string(),
            'as_select' => type_string(),
            'target_database' => type_string(),
            'target_table' => type_string(),
        ]))
            ->cast($this->client->fetchAll(
                sprintf(self::TABLES, $table === null ? '' : ' AND name = {table:String}'),
                $parameters,
            ));

        if ($tables === []) {
            return [];
        }

        $filter = $table === null ? '' : ' AND table = {table:String}';
        $columns = [];

        foreach (type_list(type_structure([
            'table' => type_string(),
            'name' => type_string(),
            'type' => type_string(),
            'position' => type_integer(),
            'default_kind' => type_string(),
            'default_expression' => type_string(),
            'comment' => type_string(),
            'compression_codec' => type_string(),
        ]))
            ->cast($this->client->fetchAll(sprintf(self::COLUMNS, $filter), $parameters)) as $row) {
            $columns[$row['table']][] = $row;
        }

        $definitions = $this->partDefinitions($filter, $parameters);
        $granularity = null;

        foreach (type_list(type_structure(['name' => type_string(), 'value' => type_integer()]))
            ->cast($this->client->fetchAll(self::GRANULARITY)) as $row) {
            $granularity = $row['value'];
        }

        $read = [];

        foreach ($tables as $row) {
            $name = $row['name'];
            $type = match (true) {
                $row['engine'] === 'MaterializedView' => SchemaObjectType::MATERIALIZED_VIEW,
                str_ends_with($row['engine'], 'View') => SchemaObjectType::VIEW,
                default => SchemaObjectType::TABLE,
            };

            if (
                $table === null
                && (
                    str_starts_with($name, '.inner_id.')
                    || str_starts_with($name, '.inner.')
                    || $this->isExcluded(new SchemaObject($type, $name, $database))
                )
            ) {
                continue;
            }

            try {
                $read[$name] = $this->build(
                    $database,
                    $row,
                    $columns[$name] ?? [],
                    $definitions[$name] ?? [],
                    $granularity,
                );
            } catch (SchemaException $e) {
                $read[$name] = $e;
            }
        }

        return $read;
    }

    /**
     * @throws InvalidArgumentException
     * @throws QueryException
     * @throws SchemaException
     */
    public function table(string $database, string $name): Table
    {
        $table = $this->read($database, $name)[$name] ?? throw SchemaException::tableNotFound($database, $name);

        return match (true) {
            $table instanceof Table => $table,
            $table instanceof SchemaException => throw $table,
            default => throw SchemaException::view($database, $name),
        };
    }

    /**
     * @param TableRow $row
     * @param list<ColumnRow> $columnRows
     * @param array<string, array<string>> $definitions by keyword and name
     *
     * @throws InvalidArgumentException
     * @throws QueryException
     * @throws SchemaException
     */
    private function build(
        string $database,
        array $row,
        array $columnRows,
        array $definitions,
        ?int $serverGranularity,
    ): MaterializedView|Table|View {
        $name = $row['name'];

        if (str_ends_with($row['engine'], 'View')) {
            return $this->view($database, $row, $columnRows);
        }

        if ($row['engine'] === 'Dictionary') {
            throw SchemaException::dictionary($database, $name);
        }

        if (str_contains($row['engine_full'] . $row['create_table_query'], '[HIDDEN]')) {
            throw SchemaException::hiddenSecret($database, $name);
        }

        $ttls = stripos($row['create_table_query'], 'ttl') === false ? [] : $this->columnTtls($database, $name);
        $columns = [];
        $elements = ['INDEX' => [], 'CONSTRAINT' => [], 'PROJECTION' => []];

        foreach ($this->splitter->atCommas($this->splitter->insideOuterBrackets($row['create_table_query'])) as $part) {
            $keyword = (string) strtok($part, ' ');

            if (str_starts_with($part, '`') && array_key_exists(count($columns), $columnRows)) {
                $columnRow = $columnRows[count($columns)];
                $columns[] = $this->column($database, $name, $part, $columnRow, $ttls[$columnRow['name']] ?? '');
            } elseif (array_key_exists($keyword, $elements)) {
                $elements[$keyword][] = $this->element($database, $name, $part, $keyword, $definitions[$keyword] ?? []);
            } else {
                throw SchemaException::unknownPart($database, $name, $part);
            }
        }

        return new Table(
            $name,
            $columns,
            $this->options(
                $database,
                $row,
                $elements['INDEX'],
                $elements['CONSTRAINT'],
                $elements['PROJECTION'],
                $serverGranularity,
            ),
            $database,
        );
    }

    /**
     * @param ColumnRow $row
     *
     * @throws InvalidArgumentException
     * @throws SchemaException
     */
    private function column(string $database, string $table, string $part, array $row, string $ttl): Column
    {
        $kind = DefaultKind::tryFrom($row['default_kind']);
        $type = $this->typeOfCreateTable($row['type']);
        $codec = $row['compression_codec'] === ''
            ? null
            : $this->splitter->insideOuterBrackets($row['compression_codec']);
        $column = new Column(
            $row['name'],
            $type,
            $kind,
            $kind === null ? null : $row['default_expression'],
            $row['comment'],
            $codec,
            $ttl === '' ? null : $ttl,
            $row['position'],
        );

        if ($column->toSql() === $part) {
            return $column;
        }

        // the server fills in this expression when an EPHEMERAL column has none
        if (
            $kind === DefaultKind::EPHEMERAL
            && $row['default_expression'] === 'defaultValueOfTypeName(' . StringLiteral::of($row['type']) . ')'
            && new Column($row['name'], $type, $kind, null, $row['comment'], $codec, $column->ttl)->toSql() === $part
        ) {
            return $column;
        }

        throw SchemaException::partNotSupported($database, $table, $part, $column->toSql());
    }

    /**
     * @param array<array-key, string> $columns that the server stores for a view, the types by name
     *
     * @throws InvalidArgumentException
     * @throws QueryException when the connection is lost
     */
    private function isColumnListOf(array $columns, string $definition): bool
    {
        $described = $this->columnsOfDefinition($definition);

        if ($described === null || array_diff_assoc($columns, $described) !== []) {
            return false;
        }

        if (count($described) === count($columns)) {
            return true;
        }

        // a view keeps the columns of its creation, but its "*" also gives the columns that a table got later
        return (
            preg_match(
                '/(?:\bSELECT|\bDISTINCT|,|\.)\s*\*/i',
                (string) preg_replace(
                    '/\'(?:\\\\.|[^\'\\\\])*\'|`(?:\\\\.|[^`\\\\])*`|"(?:\\\\.|[^"\\\\])*"|--[^\n]*|\/\*.*?\*\//s',
                    '',
                    $definition,
                ),
            ) === 1
        );
    }

    /**
     * @throws InvalidArgumentException
     * @throws QueryException when the connection is lost
     *
     * @return null|array<string, string> the types by column, null when the server refuses the definition
     */
    private function columnsOfDefinition(string $definition): ?array
    {
        try {
            $rows = $this->client->fetchAll(
                'DESCRIBE TABLE (' . $definition . ') SETTINGS print_pretty_type_names = 0',
            );
        } catch (QueryException $e) {
            return $e->getCode() === 0 ? throw $e : null;
        }

        return array_column(
            type_list(type_structure(['name' => type_string(), 'type' => type_string()]))->cast($rows),
            'type',
            'name',
        );
    }

    /**
     * @throws InvalidArgumentException
     * @throws QueryException
     *
     * @return array<string, string> by column
     */
    private function columnTtls(string $database, string $table): array
    {
        $ttls = [];

        foreach (type_list(type_structure(['name' => type_string(), 'ttl_expression' => type_string()]))
            ->cast($this->client->fetchAll(
                'DESCRIBE TABLE ' . Identifier::name($database) . '.' . Identifier::name($table),
            )) as $row) {
            $ttls[$row['name']] = $row['ttl_expression'];
        }

        return $ttls;
    }

    /**
     * @param array<string> $definitions by name
     *
     * @throws InvalidArgumentException
     * @throws SchemaException
     *
     * @return string the part without its keyword
     */
    private function element(string $database, string $table, string $part, string $keyword, array $definitions): string
    {
        foreach ($definitions as $name => $definition) {
            foreach ([(string) $name, Identifier::name((string) $name)] as $writtenName) {
                $start = $keyword . ' ' . $writtenName . ' ';

                if (!str_starts_with($part, $start)) {
                    continue;
                }

                $server = substr($part, strlen($start));

                if ($keyword === 'INDEX') {
                    $type = (int) strrpos($server, ' TYPE ');
                    $server = '(' . $this->withoutBrackets(substr($server, 0, $type)) . ')' . substr($server, $type);
                }

                return $server === $definition
                    ? substr($part, strlen($keyword) + 1)
                    : throw SchemaException::partNotSupported($database, $table, $part, $start . $definition);
            }
        }

        throw SchemaException::unknownPart($database, $table, $part);
    }

    private function isExcluded(SchemaObject $object): bool
    {
        // an object of the comparator is left when its process dies
        return (
            preg_match('/' . self::COMPARATOR_NAME_PATTERN . '/D', $object->name) === 1
            || $this->exclusionPolicy?->exclude($object) === true
        );
    }

    /**
     * @param TableRow $row
     * @param list<string> $indexes
     * @param list<string> $checks
     * @param list<string> $projections
     *
     * @throws InvalidArgumentException
     * @throws SchemaException
     */
    private function options(
        string $database,
        array $row,
        array $indexes,
        array $checks,
        array $projections,
        ?int $serverGranularity,
    ): TableOptions {
        $clauses = $this->splitter->atKeywords($row['engine_full'], [
            'PARTITION BY',
            'PRIMARY KEY',
            'ORDER BY',
            'SAMPLE BY',
            'TTL',
            'SETTINGS',
        ]);
        $keys = [];

        foreach ([
            'PARTITION BY' => 'partition_key',
            'PRIMARY KEY' => 'primary_key',
            'ORDER BY' => 'sorting_key',
            'SAMPLE BY' => 'sampling_key',
        ] as $keyword => $field) {
            $keys[$keyword] = $this->withoutBrackets($row[$field]);

            // both texts are the same key, only the backticks differ
            if (
                array_key_exists($keyword, $clauses)
                && str_replace('`', '', $this->withoutBrackets($clauses[$keyword])) !== str_replace(
                    '`',
                    '',
                    $keys[$keyword],
                )
            ) {
                throw SchemaException::partNotSupported(
                    $database,
                    $row['name'],
                    $keyword . ' ' . $clauses[$keyword],
                    $keyword . ' (' . $keys[$keyword] . ')',
                );
            }
        }

        return new TableOptions(
            engine: $clauses[''],
            orderBy: $this->splitter->atCommas($keys['ORDER BY']),
            primaryKey: $keys['PRIMARY KEY'] === $keys['ORDER BY']
                ? []
                : $this->splitter->atCommas($keys['PRIMARY KEY']),
            partitionBy: $keys['PARTITION BY'] === '' ? null : $keys['PARTITION BY'],
            sampleBy: $keys['SAMPLE BY'] === '' ? null : $keys['SAMPLE BY'],
            ttl: $clauses['TTL'] ?? null,
            settings: $this->settings($database, $row['name'], $clauses['SETTINGS'] ?? '', $serverGranularity),
            indexes: $indexes,
            checks: $checks,
            projections: $projections,
            comment: $row['comment'],
        );
    }

    /**
     * @throws InvalidArgumentException
     * @throws SchemaException
     *
     * @return array<string, float|int|string>
     */
    private function settings(string $database, string $table, string $text, ?int $serverGranularity): array
    {
        $settings = [];

        foreach ($this->splitter->atCommas($text) as $setting) {
            [$name, $value] = [...explode(' = ', $setting, 2), ''];
            $settings[$name] = match (true) {
                str_starts_with($value, "'") => StringLiteral::textOf($value),
                (string) (int) $value === $value => (int) $value,
                sprintf('%.*H', -1, (float) $value) === $value => (float) $value,
                default => throw SchemaException::unknownPart($database, $table, 'SETTINGS ' . $setting),
            };
        }

        // the server writes its own value into every MergeTree table that has none
        if (($settings['index_granularity'] ?? null) === $serverGranularity) {
            unset($settings['index_granularity']);
        }

        return $settings;
    }

    /**
     * @param array<string, string> $parameters
     *
     * @throws InvalidArgumentException
     * @throws QueryException
     *
     * @return array<array-key, array<string, array<string>>> by table, keyword and name
     */
    private function partDefinitions(string $filter, array $parameters): array
    {
        $definitions = [];

        foreach (type_list(type_structure([
            'table' => type_string(),
            'name' => type_string(),
            'type_full' => type_string(),
            'expr' => type_string(),
            'granularity' => type_string(),
        ]))
            ->cast($this->client->fetchAll(sprintf(self::INDEXES, $filter), $parameters)) as $row) {
            $definitions[$row['table']]['INDEX'][$row['name']] = sprintf(
                '(%s) TYPE %s GRANULARITY %s',
                $this->withoutBrackets($row['expr']),
                $row['type_full'],
                $row['granularity'],
            );
        }

        foreach (type_list(type_structure([
            'table' => type_string(),
            'name' => type_string(),
            'type' => type_string(),
            'expression' => type_string(),
        ]))
            ->cast($this->client->fetchAll(sprintf(self::CHECKS, $filter), $parameters)) as $row) {
            $definitions[$row['table']]['CONSTRAINT'][$row['name']] = $row['type'] . ' ' . $row['expression'];
        }

        foreach (type_list(type_structure([
            'table' => type_string(),
            'name' => type_string(),
            'query' => type_string(),
        ]))
            ->cast($this->client->fetchAll(sprintf(self::PROJECTIONS, $filter), $parameters)) as $row) {
            $definitions[$row['table']]['PROJECTION'][$row['name']] = '(' . $row['query'] . ')';
        }

        return $definitions;
    }

    /**
     * @throws InvalidArgumentException
     * @throws SchemaException
     */
    private function sqlFunction(string $name, string $query): SqlFunction
    {
        foreach ([$name, Identifier::name($name)] as $writtenName) {
            $start = 'CREATE FUNCTION ' . $writtenName . ' AS ';

            if (str_starts_with($query, $start)) {
                return new SqlFunction($name, substr($query, strlen($start)));
            }
        }

        throw SchemaException::functionNotSupported($name, $query);
    }

    private function typeOfCreateTable(string $type): string
    {
        // system.columns has max_types=3, and the CREATE text has max_types = 3
        return (string) preg_replace_callback(
            "/'(?:[^'\\\\]|\\\\.)*'|`(?:[^`\\\\]|\\\\.)*`|(?<=\w)=(?=\w)/s",
            static fn(array $match): string => $match[0] === '=' ? ' = ' : $match[0],
            $type,
        );
    }

    /**
     * @param TableRow $row
     * @param list<ColumnRow> $columnRows
     *
     * @throws InvalidArgumentException
     * @throws QueryException
     * @throws SchemaException
     */
    private function view(string $database, array $row, array $columnRows): MaterializedView|View
    {
        $isMaterialized = $row['engine'] === 'MaterializedView';
        $columns = [];

        foreach ($columnRows as $columnRow) {
            $columns[] = new Column($columnRow['name'], $this->typeOfCreateTable($columnRow['type']))->toSql();
        }

        $written = sprintf(
            'CREATE %s %s.%s%s%s AS %s',
            $isMaterialized ? 'MATERIALIZED VIEW' : 'VIEW',
            Identifier::name($database),
            Identifier::name($row['name']),
            $isMaterialized
                ? ' TO ' . Identifier::name($row['target_database']) . '.' . Identifier::name($row['target_table'])
                : '',
            $columns === [] ? '' : ' (' . implode(', ', $columns) . ')',
            $row['as_select'],
        );

        // both texts are the same view, only the backticks differ
        if (
            str_replace('`', '', $written) !== str_replace('`', '', $row['create_table_query'])
            || str_contains($row['target_database'] . $row['target_table'], '.')
            || $columnRows !== []
            && !$this->isColumnListOf(array_column($columnRows, 'type', 'name'), $row['as_select'])
        ) {
            throw SchemaException::viewNotSupported($database, $row['name']);
        }

        return $isMaterialized
            ? new MaterializedView(
                $row['name'],
                $row['target_database'] === $database
                    ? $row['target_table']
                    : $row['target_database'] . '.' . $row['target_table'],
                $row['as_select'],
                $database,
            )
            : new View($row['name'], $row['as_select'], $database);
    }

    /**
     * @throws InvalidArgumentException
     */
    private function withoutBrackets(string $text): string
    {
        while (str_starts_with($text, '(') || str_starts_with($text, 'tuple(')) {
            $inside = $this->splitter->insideOuterBrackets($text);

            if ($text !== '(' . $inside . ')' && $text !== 'tuple(' . $inside . ')') {
                break;
            }

            $text = $inside;
        }

        return $text;
    }
}
