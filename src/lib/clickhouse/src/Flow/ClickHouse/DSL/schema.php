<?php

declare(strict_types=1);

namespace Flow\ClickHouse\DSL;

use Flow\ClickHouse\Client\Client;
use Flow\ClickHouse\Schema\Catalog;
use Flow\ClickHouse\Schema\CatalogProvider;
use Flow\ClickHouse\Schema\ChainCatalogProvider;
use Flow\ClickHouse\Schema\ClientCatalogProvider;
use Flow\ClickHouse\Schema\Column;
use Flow\ClickHouse\Schema\Database;
use Flow\ClickHouse\Schema\DefaultKind;
use Flow\ClickHouse\Schema\Diff\CatalogComparator;
use Flow\ClickHouse\Schema\Diff\RenameStrategy;
use Flow\ClickHouse\Schema\Exclusion\AnyExclusionPolicy;
use Flow\ClickHouse\Schema\Exclusion\ExclusionPolicy;
use Flow\ClickHouse\Schema\Exclusion\NameExclusionPolicy;
use Flow\ClickHouse\Schema\Exclusion\SchemaObjectType;
use Flow\ClickHouse\Schema\Exclusion\ScopedExclusionPolicy;
use Flow\ClickHouse\Schema\ManualCatalogProvider;
use Flow\ClickHouse\Schema\MaterializedView;
use Flow\ClickHouse\Schema\SqlFunction;
use Flow\ClickHouse\Schema\Table;
use Flow\ClickHouse\Schema\TableOptions;
use Flow\ClickHouse\Schema\View;
use Flow\Documentation\Attribute\DocumentationDSL;
use Flow\Documentation\Attribute\Module;
use Flow\Documentation\Attribute\Type as DSLType;
use InvalidArgumentException;

/**
 * Create a catalog: the databases and the SQL functions of a ClickHouse server as a value.
 *
 * @param list<Database> $databases
 * @param list<SqlFunction> $functions
 *
 * @example
 * $catalog = clickhouse_catalog([clickhouse_database('shop', [$orders])]);
 */
#[DocumentationDSL(module: Module::CLICKHOUSE, type: DSLType::HELPER)]
function clickhouse_catalog(array $databases, array $functions = []): Catalog
{
    return new Catalog($databases, $functions);
}

/**
 * Create the comparator of two catalogs. It lets the server write both sides, so the client needs the right to create and drop tables, views and functions.
 *
 * @param null|RenameStrategy $renameStrategy by default similar names are a rename
 *
 * @example
 * $statements = clickhouse_catalog_comparator($client)->compare($source, $target)->generate();
 */
#[DocumentationDSL(module: Module::CLICKHOUSE, type: DSLType::HELPER)]
function clickhouse_catalog_comparator(Client $client, ?RenameStrategy $renameStrategy = null): CatalogComparator
{
    return new CatalogComparator($client, $renameStrategy);
}

/**
 * Merge the catalogs of several providers. If two of them have an object of one name, the last provider wins.
 *
 * @example
 * $provider = clickhouse_chain_catalog_provider($shopProvider, $statsProvider);
 */
#[DocumentationDSL(module: Module::CLICKHOUSE, type: DSLType::HELPER)]
function clickhouse_chain_catalog_provider(CatalogProvider ...$providers): ChainCatalogProvider
{
    return new ChainCatalogProvider(...$providers);
}

/**
 * Read a catalog from a ClickHouse server. Catalog::$unmanaged has the names of the objects that a catalog cannot describe.
 *
 * @param null|list<string> $databases null: the database of the connection
 * @param null|ExclusionPolicy $exclusionPolicy an excluded object is not in the catalog
 *
 * @example
 * $catalog = clickhouse_client_catalog_provider($client)->get();
 * $catalog = clickhouse_client_catalog_provider($client, ['shop'], clickhouse_exclude_starts_with('tmp_'))->get();
 */
#[DocumentationDSL(module: Module::CLICKHOUSE, type: DSLType::HELPER)]
function clickhouse_client_catalog_provider(
    Client $client,
    ?array $databases = null,
    ?ExclusionPolicy $exclusionPolicy = null,
): CatalogProvider {
    return new ClientCatalogProvider($client, $databases, $exclusionPolicy);
}

/**
 * Create a column of a ClickHouse table.
 *
 * The type, the default expression, the codec and the TTL are SQL text and are not quoted.
 *
 * @param null|string $codec without CODEC, for example "Delta, ZSTD"
 *
 * @throws InvalidArgumentException
 *
 * @example
 * $column = clickhouse_column('note', 'Nullable(String)', comment: 'free text');
 * $column = clickhouse_column('day', 'Date', DefaultKind::MATERIALIZED, 'toDate(created)');
 */
#[DocumentationDSL(module: Module::CLICKHOUSE, type: DSLType::HELPER)]
function clickhouse_column(
    string $name,
    string $type,
    ?DefaultKind $defaultKind = null,
    ?string $defaultExpression = null,
    ?string $comment = null,
    ?string $codec = null,
    ?string $ttl = null,
): Column {
    return new Column($name, $type, $defaultKind, $defaultExpression, $comment, $codec, $ttl);
}

/**
 * Create a database of a catalog. Its tables and views get the name of the database.
 *
 * @param list<Table> $tables
 * @param list<View> $views
 * @param list<MaterializedView> $materializedViews
 *
 * @throws InvalidArgumentException
 *
 * @example
 * $database = clickhouse_database('shop', [clickhouse_table('orders', [clickhouse_column('id', 'UInt64')])]);
 */
#[DocumentationDSL(module: Module::CLICKHOUSE, type: DSLType::HELPER)]
function clickhouse_database(
    string $name,
    array $tables = [],
    array $views = [],
    array $materializedViews = [],
): Database {
    return new Database($name, $tables, $views, $materializedViews);
}

/**
 * Exclude an object when at least one of the policies excludes it.
 *
 * @example
 * $policy = clickhouse_exclude_any(clickhouse_exclude_exact('orders'), clickhouse_exclude_starts_with('tmp_'));
 */
#[DocumentationDSL(module: Module::CLICKHOUSE, type: DSLType::HELPER)]
function clickhouse_exclude_any(ExclusionPolicy ...$policies): ExclusionPolicy
{
    return new AnyExclusionPolicy(...$policies);
}

/**
 * Exclude every table and view of a database. A function belongs to no database, so it stays.
 *
 * @example
 * $policy = clickhouse_exclude_database('staging');
 */
#[DocumentationDSL(module: Module::CLICKHOUSE, type: DSLType::HELPER)]
function clickhouse_exclude_database(string $name): ExclusionPolicy
{
    return new ScopedExclusionPolicy(NameExclusionPolicy::any(), database: $name);
}

/**
 * Exclude the objects whose name ends with this text.
 *
 * @example
 * $policy = clickhouse_exclude_ends_with('_old');
 */
#[DocumentationDSL(module: Module::CLICKHOUSE, type: DSLType::HELPER)]
function clickhouse_exclude_ends_with(string $suffix): ExclusionPolicy
{
    return NameExclusionPolicy::endsWith($suffix);
}

/**
 * Exclude the objects with exactly this name, without the database.
 *
 * @example
 * $policy = clickhouse_exclude_exact('orders');
 */
#[DocumentationDSL(module: Module::CLICKHOUSE, type: DSLType::HELPER)]
function clickhouse_exclude_exact(string $name): ExclusionPolicy
{
    return NameExclusionPolicy::exact($name);
}

/**
 * Exclude the objects whose name matches a regular expression.
 *
 * @param string $pattern with delimiters, for example "/^cache_\d+$/"
 *
 * @throws InvalidArgumentException
 *
 * @example
 * $policy = clickhouse_exclude_pattern('/^cache_\d+$/');
 */
#[DocumentationDSL(module: Module::CLICKHOUSE, type: DSLType::HELPER)]
function clickhouse_exclude_pattern(string $pattern): ExclusionPolicy
{
    return NameExclusionPolicy::pattern($pattern);
}

/**
 * Limit a policy to one type of object, to one database, or to both.
 *
 * @example
 * $policy = clickhouse_exclude_scoped(clickhouse_exclude_starts_with('tmp_'), SchemaObjectType::TABLE, 'shop');
 */
#[DocumentationDSL(module: Module::CLICKHOUSE, type: DSLType::HELPER)]
function clickhouse_exclude_scoped(
    ExclusionPolicy $policy,
    ?SchemaObjectType $type = null,
    ?string $database = null,
): ExclusionPolicy {
    return new ScopedExclusionPolicy($policy, $type, $database);
}

/**
 * Exclude the objects whose name starts with this text.
 *
 * @example
 * $policy = clickhouse_exclude_starts_with('tmp_');
 */
#[DocumentationDSL(module: Module::CLICKHOUSE, type: DSLType::HELPER)]
function clickhouse_exclude_starts_with(string $prefix): ExclusionPolicy
{
    return NameExclusionPolicy::startsWith($prefix);
}

/**
 * Give a catalog that you wrote in PHP to code that needs a provider.
 *
 * @example
 * $provider = clickhouse_manual_catalog_provider(clickhouse_catalog([clickhouse_database('shop', [$orders])]));
 */
#[DocumentationDSL(module: Module::CLICKHOUSE, type: DSLType::HELPER)]
function clickhouse_manual_catalog_provider(Catalog $catalog): CatalogProvider
{
    return new ManualCatalogProvider($catalog);
}

/**
 * Create a materialized view that writes its rows to a target table. The definition is SQL text and is not quoted.
 *
 * @param string $targetTable "table" or "database.table"
 *
 * @throws InvalidArgumentException
 *
 * @example
 * $view = clickhouse_materialized_view('daily_mv', 'daily', 'SELECT day, count() AS orders FROM orders GROUP BY day');
 */
#[DocumentationDSL(module: Module::CLICKHOUSE, type: DSLType::HELPER)]
function clickhouse_materialized_view(
    string $name,
    string $targetTable,
    string $definition,
    ?string $database = null,
): MaterializedView {
    return new MaterializedView($name, $targetTable, $definition, $database);
}

/**
 * Create a SQL function. The expression is SQL text and is not quoted.
 *
 * @throws InvalidArgumentException
 *
 * @example
 * $function = clickhouse_sql_function('linear', '(x, k) -> x * k');
 */
#[DocumentationDSL(module: Module::CLICKHOUSE, type: DSLType::HELPER)]
function clickhouse_sql_function(string $name, string $expression): SqlFunction
{
    return new SqlFunction($name, $expression);
}

/**
 * Create a ClickHouse view as a value. The definition is SQL text and is not quoted.
 *
 * @throws InvalidArgumentException
 *
 * @example
 * $view = clickhouse_view('big_orders', 'SELECT * FROM orders WHERE price > 1000');
 */
#[DocumentationDSL(module: Module::CLICKHOUSE, type: DSLType::HELPER)]
function clickhouse_view(string $name, string $definition, ?string $database = null): View
{
    return new View($name, $definition, $database);
}

/**
 * Create a ClickHouse table as a value. Its toSql() is the CREATE TABLE statement.
 *
 * @param list<Column> $columns
 *
 * @throws InvalidArgumentException
 *
 * @example
 * $table = clickhouse_table('orders', [clickhouse_column('id', 'UInt64')], clickhouse_table_options(orderBy: ['id']));
 * $client->execute($table->toSql());
 */
#[DocumentationDSL(module: Module::CLICKHOUSE, type: DSLType::HELPER)]
function clickhouse_table(
    string $name,
    array $columns,
    TableOptions $options = new TableOptions(),
    ?string $database = null,
): Table {
    return new Table($name, $columns, $options, $database);
}

/**
 * Create the options of a ClickHouse table. Keys, expressions, the engine and the TTL are SQL text and are not quoted.
 *
 * @param string $engine with its arguments, for example "ReplacingMergeTree(version)"
 * @param list<string> $orderBy SQL expressions
 * @param list<string> $primaryKey SQL expressions, a prefix of $orderBy
 * @param array<string, float|int|string> $settings
 * @param list<string> $indexes without INDEX, for example "idx price TYPE minmax GRANULARITY 1"
 * @param list<string> $checks without CONSTRAINT, for example "positive CHECK price >= 0"
 * @param list<string> $projections without PROJECTION, for example "by_day (SELECT day, count() GROUP BY day)"
 *
 * @example
 * $options = clickhouse_table_options(orderBy: ['customer_id', 'id'], partitionBy: 'toYYYYMM(day)');
 * $options = clickhouse_table_options('ReplacingMergeTree(version)', orderBy: ['id']);
 */
#[DocumentationDSL(module: Module::CLICKHOUSE, type: DSLType::HELPER)]
function clickhouse_table_options(
    string $engine = 'MergeTree',
    array $orderBy = [],
    array $primaryKey = [],
    ?string $partitionBy = null,
    ?string $sampleBy = null,
    ?string $ttl = null,
    array $settings = [],
    array $indexes = [],
    array $checks = [],
    array $projections = [],
    ?string $comment = null,
): TableOptions {
    return new TableOptions(
        $engine,
        $orderBy,
        $primaryKey,
        $partitionBy,
        $sampleBy,
        $ttl,
        $settings,
        $indexes,
        $checks,
        $projections,
        $comment,
    );
}
