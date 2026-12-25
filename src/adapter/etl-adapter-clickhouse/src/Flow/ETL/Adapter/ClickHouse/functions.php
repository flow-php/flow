<?php

declare(strict_types=1);

namespace Flow\ETL\Adapter\ClickHouse;

use Flow\ClickHouse\Client\Client;
use Flow\ClickHouse\Exception\TypeMappingException;
use Flow\ClickHouse\Schema\Table;
use Flow\ClickHouse\Schema\TableOptions;
use Flow\ClickHouse\Schema\TypesMap;
use Flow\Documentation\Attribute\DocumentationDSL;
use Flow\Documentation\Attribute\Module;
use Flow\Documentation\Attribute\Type as DSLType;
use Flow\ETL\Adapter\ClickHouse\IO\Extractor\ClickHousePagedExtractor;
use Flow\ETL\Adapter\ClickHouse\IO\Extractor\ClickHouseStreamExtractor;
use Flow\ETL\Adapter\ClickHouse\IO\Extractor\Pagination\Key;
use Flow\ETL\Adapter\ClickHouse\IO\Extractor\Pagination\KeySet;
use Flow\ETL\Adapter\ClickHouse\IO\Extractor\Pagination\KeySetPagination;
use Flow\ETL\Adapter\ClickHouse\IO\Extractor\Pagination\LimitOffsetPagination;
use Flow\ETL\Adapter\ClickHouse\IO\Extractor\Pagination\Order;
use Flow\ETL\Adapter\ClickHouse\IO\Loader\ClickHouseLoader;
use Flow\ETL\Adapter\ClickHouse\IO\Loader\LoaderOptions\DeleteOptions;
use Flow\ETL\Adapter\ClickHouse\IO\Loader\LoaderOptions\UpdateOptions;
use Flow\ETL\Adapter\ClickHouse\Values\Schema\SchemaConverter;
use Flow\ETL\Adapter\ClickHouse\Values\Schema\SortingStrategy\TypeStrategy;
use Flow\ETL\Foundation\Exception\InvalidArgumentException;
use Flow\ETL\Values\Schema;

/**
 * Create a ClickHouse extractor that reads the result of one query while the server produces it.
 *
 * Rows yielded before an error in the middle of the stream are already delivered.
 *
 * @param array<string, \BackedEnum|\DateTimeInterface|\Stringable|list<mixed>|null|scalar> $parameters values for the {name:Type} placeholders of the query
 *
 * @example
 * from_clickhouse_stream($client, 'SELECT id, name FROM events WHERE id > {min:UInt64}', ['min' => 100])
 */
#[DocumentationDSL(module: Module::CLICKHOUSE, type: DSLType::EXTRACTOR)]
function from_clickhouse_stream(Client $client, string $query, array $parameters = []): ClickHouseStreamExtractor
{
    return new ClickHouseStreamExtractor($client, $query, $parameters);
}

/**
 * Create a ClickHouse extractor that reads pages, each one after the last key of the page before.
 *
 * Each page runs the query again. Use from_clickhouse_stream() unless the read must survive a lost connection.
 *
 * @param KeySet $keySet non-null columns of the result that together are unique
 * @param array<string, \BackedEnum|\DateTimeInterface|\Stringable|list<mixed>|null|scalar> $parameters values for the {name:Type} placeholders of the query, names must not start with "flow_"
 *
 * @example
 * from_clickhouse_key_set($client, 'SELECT * FROM orders', clickhouse_pagination_key_set(clickhouse_pagination_key_asc('id')))
 */
#[DocumentationDSL(module: Module::CLICKHOUSE, type: DSLType::EXTRACTOR)]
function from_clickhouse_key_set(
    Client $client,
    string $query,
    KeySet $keySet,
    array $parameters = [],
): ClickHousePagedExtractor {
    return new ClickHousePagedExtractor($client, $query, new KeySetPagination($keySet), $parameters);
}

/**
 * Create a ClickHouse extractor that reads pages with LIMIT and OFFSET.
 *
 * The server reads and drops all rows before the offset, so from_clickhouse_key_set() is faster for large results.
 *
 * @param KeySet $orderBy non-null columns of the result that together are unique
 * @param array<string, \BackedEnum|\DateTimeInterface|\Stringable|list<mixed>|null|scalar> $parameters values for the {name:Type} placeholders of the query, names must not start with "flow_"
 *
 * @example
 * from_clickhouse_limit_offset($client, 'SELECT * FROM orders', clickhouse_pagination_key_set(clickhouse_pagination_key_asc('id')))
 */
#[DocumentationDSL(module: Module::CLICKHOUSE, type: DSLType::EXTRACTOR)]
function from_clickhouse_limit_offset(
    Client $client,
    string $query,
    KeySet $orderBy,
    array $parameters = [],
): ClickHousePagedExtractor {
    return new ClickHousePagedExtractor($client, $query, new LimitOffsetPagination($orderBy), $parameters);
}

#[DocumentationDSL(module: Module::CLICKHOUSE, type: DSLType::HELPER)]
function clickhouse_pagination_key_asc(string $column): Key
{
    return new Key($column, Order::ASC);
}

#[DocumentationDSL(module: Module::CLICKHOUSE, type: DSLType::HELPER)]
function clickhouse_pagination_key_desc(string $column): Key
{
    return new Key($column, Order::DESC);
}

#[DocumentationDSL(module: Module::CLICKHOUSE, type: DSLType::HELPER)]
function clickhouse_pagination_key_set(Key ...$keys): KeySet
{
    return new KeySet(...$keys);
}

/**
 * Create the delete options of the ClickHouse loader.
 *
 * @param non-empty-list<string> $primaryKeys the columns that find a row
 */
#[DocumentationDSL(module: Module::CLICKHOUSE, type: DSLType::HELPER)]
function clickhouse_delete_options(array $primaryKeys): DeleteOptions
{
    return new DeleteOptions($primaryKeys);
}

/**
 * Create the update options of the ClickHouse loader.
 *
 * @param non-empty-list<string> $primaryKeys the columns that find a row
 */
#[DocumentationDSL(module: Module::CLICKHOUSE, type: DSLType::HELPER)]
function clickhouse_update_options(array $primaryKeys): UpdateOptions
{
    return new UpdateOptions($primaryKeys);
}

/**
 * Create a ClickHouse loader. Each batch is one INSERT, so write large batches.
 *
 * @param string $table the name of the table, with the database when it is another one: "analytics.events"
 *
 * @example
 * data_frame()->read(from_csv('events.csv'))->batchSize(50_000)->write(to_clickhouse_table($client, 'events'))->run()
 */
#[DocumentationDSL(module: Module::CLICKHOUSE, type: DSLType::LOADER)]
function to_clickhouse_table(Client $client, string $table): ClickHouseLoader
{
    return new ClickHouseLoader($client, $table);
}

/**
 * Convert a Flow Schema into a ClickHouse table. ClickHouseMetadata on a column says what its Flow type cannot say.
 *
 * @param null|TableOptions $options the engine and all else that is not a part of a column
 *
 * @throws InvalidArgumentException
 * @throws TypeMappingException
 *
 * @example
 * $table = to_clickhouse_schema_table(schema(int_schema('id', metadata: ClickHouseMetadata::sortingKey())), 'orders');
 * $client->execute($table->toSql());
 */
#[DocumentationDSL(module: Module::CLICKHOUSE, type: DSLType::HELPER)]
function to_clickhouse_schema_table(
    Schema $schema,
    string $tableName,
    ?string $database = null,
    TypesMap $typesMap = new TypesMap(),
    ?TableOptions $options = null,
): Table {
    return new SchemaConverter($typesMap)->toClickHouseTable($schema, $tableName, $database, $options);
}

/**
 * Convert a ClickHouse table into a Flow Schema. Pass the options of the table on to create an equal table.
 *
 * @throws TypeMappingException
 *
 * @example
 * $schema = clickhouse_table_to_flow_schema($client->table('orders'));
 */
#[DocumentationDSL(module: Module::CLICKHOUSE, type: DSLType::HELPER)]
function clickhouse_table_to_flow_schema(Table $table, TypesMap $typesMap = new TypesMap()): Schema
{
    return new SchemaConverter($typesMap)->toFlowSchema($table);
}

/**
 * Sort the columns of a schema: the keys first, then by ClickHouse type, then by name.
 *
 * @example
 * $schema = $schema->sort(clickhouse_schema_sort_by_type());
 */
#[DocumentationDSL(module: Module::CLICKHOUSE, type: DSLType::HELPER)]
function clickhouse_schema_sort_by_type(TypesMap $typesMap = new TypesMap()): TypeStrategy
{
    return new TypeStrategy($typesMap);
}
