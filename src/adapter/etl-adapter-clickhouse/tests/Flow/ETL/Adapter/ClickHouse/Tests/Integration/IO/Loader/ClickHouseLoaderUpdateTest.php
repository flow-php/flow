<?php

declare(strict_types=1);

namespace Flow\ETL\Adapter\ClickHouse\Tests\Integration\IO\Loader;

use DateInterval;
use DateTimeImmutable;
use Flow\ClickHouse\Exception\QueryException;
use Flow\ClickHouse\Tests\Context\TransportsContext;
use Flow\ETL\Adapter\ClickHouse\IO\Loader\Operation;
use Flow\ETL\Adapter\ClickHouse\Tests\Integration\ClickHouseTestCase;
use Flow\ETL\Foundation\Exception\RuntimeException;
use Flow\ETL\Values\Schema\Definitions;
use Flow\Types\Type;
use Generator;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\Attributes\DataProviderExternal;

use function array_map;
use function bin2hex;
use function Flow\ETL\Adapter\ClickHouse\clickhouse_update_options;
use function Flow\ETL\Adapter\ClickHouse\from_clickhouse_stream;
use function Flow\ETL\Adapter\ClickHouse\to_clickhouse_table;
use function Flow\ETL\DSL\array_to_rows;
use function Flow\ETL\DSL\df;
use function Flow\ETL\DSL\flow_context;
use function Flow\ETL\DSL\from_array;
use function Flow\ETL\DSL\int_schema;
use function Flow\ETL\DSL\schema;
use function Flow\ETL\DSL\string_schema;
use function Flow\Types\DSL\type_boolean;
use function Flow\Types\DSL\type_date;
use function Flow\Types\DSL\type_datetime;
use function Flow\Types\DSL\type_float;
use function Flow\Types\DSL\type_integer;
use function Flow\Types\DSL\type_list;
use function Flow\Types\DSL\type_map;
use function Flow\Types\DSL\type_numeric_string;
use function Flow\Types\DSL\type_optional;
use function Flow\Types\DSL\type_string;
use function Flow\Types\DSL\type_structure;
use function Flow\Types\DSL\type_time;
use function Flow\Types\DSL\type_uuid;
use function random_bytes;
use function range;
use function str_repeat;

final class ClickHouseLoaderUpdateTest extends ClickHouseTestCase
{
    /**
     * @return Generator<string, list<mixed>>
     */
    public static function operations(): Generator
    {
        yield from TransportsContext::withCases([
            [Operation::UPDATE],
            [Operation::LIGHTWEIGHT_UPDATE],
        ]);
    }

    /**
     * @return Generator<string, list<mixed>>
     */
    public static function values(): Generator
    {
        $instant = new DateTimeImmutable('2026-07-15 10:34:56.123456 UTC');
        $time = new DateInterval('PT10H20M30S');
        $time->f = 0.123456;
        $text = "it's\t\"a\"\n\\ 🐘";

        yield from TransportsContext::withCases([
            'String' => ['String', type_string(), $text, "''"],
            'LowCardinality' => ['LowCardinality(String)', type_string(), $text, "''"],
            'enum' => ["Enum8('a' = 1, 'b, }' = 2)", type_string(), 'b, }', "'a'"],
            'uuid' => ['UUID', type_uuid(), '019d9293-793d-7036-918a-f19abffd545c', 'generateUUIDv4()'],
            'Int64' => ['Int64', type_integer(), -5, '1'],
            'UInt64' => ['UInt64', type_numeric_string(), '18446744073709551615', '1'],
            'Decimal' => ['Decimal(38, 10)', type_numeric_string(), '1234567890123456789012345678.0123456789', '1'],
            'Float64' => ['Float64', type_float(), 0.1, '1'],
            'Bool' => ['Bool', type_boolean(), true, 'false'],
            'Date' => ['Date', type_date(), new DateTimeImmutable('2149-06-06 UTC'), "'2026-01-01'"],
            'Date32' => ['Date32', type_date(), new DateTimeImmutable('1900-01-01 UTC'), "'2026-01-01'"],
            'DateTime' => ['DateTime', type_datetime(), new DateTimeImmutable('2026-07-15 10:34:56 UTC'), '1'],
            'DateTime64' => ["DateTime64(6, 'Europe/Warsaw')", type_datetime('Europe/Warsaw'), $instant, '1'],
            'Time64' => ['Time64(6)', type_time(), $time, "'00:00:00'"],
            'aggregate' => ['SimpleAggregateFunction(max, UInt32)', type_integer(), 7, '1'],
            'NULL' => ['Nullable(String)', type_optional(type_string()), null, "'a'"],
            'Array' => [
                'Array(Nullable(String))',
                type_list(type_optional(type_string())),
                [$text, null, 'NULL'],
                '[]',
            ],
            'Array of dates' => ['Array(DateTime64(6))', type_list(type_datetime()), [$instant], '[]'],
            'Map' => ['Map(String, Int64)', type_map(type_string(), type_integer()), ["k'" => 1], 'map()'],
            'empty Map' => ['Map(String, Int64)', type_map(type_string(), type_integer()), [], "map('a', 1)"],
            'Tuple' => [
                'Tuple(a Int64, b Nullable(String), at DateTime64(6), t Time64(6))',
                type_structure([
                    'a' => type_integer(),
                    'b' => type_optional(type_string()),
                    'at' => type_datetime(),
                    't' => type_time(),
                ]),
                ['a' => 1, 'b' => null, 'at' => $instant, 't' => $time],
                "(0, 'b', 0, '00:00:00')",
            ],
            'Array of Maps' => [
                'Array(Map(String, Int64))',
                type_list(type_map(type_string(), type_integer())),
                [['a' => 1], []],
                '[]',
            ],
        ]);
    }

    /**
     * @param Type<mixed> $type
     */
    #[DataProvider('values')]
    public function test_a_value_of_each_type(
        string $transport,
        string $column,
        Type $type,
        mixed $value,
        string $before,
    ): void {
        $this->client = $this->client($transport);
        $this->createTable('update_value', "id UInt32, v {$column}");
        $this->client->execute("INSERT INTO update_value SELECT number, {$before} FROM numbers(3)");
        $other = $this->client->fetchAll('SELECT * FROM update_value WHERE id != 1 ORDER BY id');
        $rows = array_to_rows([['id' => 1, 'v' => $value]], schema(int_schema('id'), Definitions::of('v', $type)));

        to_clickhouse_table($this->client, 'update_value')
            ->withOperation(Operation::UPDATE)
            ->withUpdateOptions(clickhouse_update_options(['id']))
            ->load($rows, flow_context()->backend());

        static::assertEquals(
            $rows->toArray(),
            df()
                ->read(from_clickhouse_stream($this->client, 'SELECT * FROM update_value WHERE id = 1'))
                ->fetch()
                ->toArray(),
        );
        static::assertSame($other, $this->client->fetchAll('SELECT * FROM update_value WHERE id != 1 ORDER BY id'));
    }

    #[DataProvider('operations')]
    public function test_update_by_one_key_keeps_the_other_rows_and_columns(
        string $transport,
        Operation $operation,
    ): void {
        $this->client = $this->client($transport);
        $this->tables[] = 'update_one';
        $this->client->execute('DROP TABLE IF EXISTS update_one');
        $this->client->execute(
            'CREATE TABLE update_one (id UInt32, name String, price UInt32) ENGINE = MergeTree ORDER BY id SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1',
        );
        $this->client->execute("INSERT INTO update_one VALUES (1, 'a', 1), (2, 'b', 2), (3, 'c', 3), (4, 'd', 4)");

        df()
            ->read(from_array(
                [['price' => 20, 'id' => 2], ['price' => 30, 'id' => 3], ['price' => 90, 'id' => 9]],
                schema(int_schema('price'), int_schema('id')),
            ))
            ->write(
                to_clickhouse_table($this->client, 'update_one')
                    ->withOperation($operation)
                    ->withUpdateOptions(clickhouse_update_options(['id'])),
            )
            ->run();

        static::assertSame(
            [
                ['id' => 1, 'name' => 'a', 'price' => 1],
                ['id' => 2, 'name' => 'b', 'price' => 20],
                ['id' => 3, 'name' => 'c', 'price' => 30],
                ['id' => 4, 'name' => 'd', 'price' => 4],
            ],
            $this->client->fetchAll('SELECT * FROM update_one ORDER BY id'),
        );
    }

    #[DataProviderExternal(TransportsContext::class, 'transports')]
    public function test_only_a_connection_over_http_cuts_the_rows_at_the_parameter_limit(string $transport): void
    {
        $table = 'loader_update_batches_' . bin2hex(random_bytes(4));
        $this->createTable($table, 'id UInt32, v String');
        $this->client->execute("INSERT INTO {$table} SELECT number, 'seed' FROM numbers(5000)");

        to_clickhouse_table($this->client($transport), $table)
            ->withOperation(Operation::UPDATE)
            ->withUpdateOptions(clickhouse_update_options(['id']))
            ->load(
                array_to_rows(
                    array_map(
                        static fn(int $id): array => [
                            'id' => $id,
                            'v' => str_repeat('x', 100) . $id,
                        ],
                        range(0, 4_999),
                    ),
                    schema(int_schema('id'), string_schema('v')),
                ),
                flow_context()->backend(),
            );

        $this->client->execute('SYSTEM FLUSH LOGS');

        static::assertSame(
            [['statements' => $transport === 'curl' ? 5 : 1]],
            $this->client->fetchAll(
                "SELECT toUInt8(count()) AS statements FROM system.query_log WHERE type = 'QueryFinish' AND query_kind = 'Alter' AND has(tables, concat(currentDatabase(), '.', {table:String}))",
                ['table' => $table],
            ),
        );
        static::assertSame(
            [['changed' => 5_000]],
            $this->client->fetchAll("SELECT toUInt32(countIf(v != 'seed')) AS changed FROM {$table}"),
        );
    }

    #[DataProviderExternal(TransportsContext::class, 'transports')]
    public function test_columns_with_a_number_as_their_name(string $transport): void
    {
        $this->client = $this->client($transport);
        $this->createTable('update_number_name', '`1` UInt32, `2` UInt32, `3` String');
        $this->client->execute("INSERT INTO update_number_name VALUES (7, 1, 'a'), (7, 2, 'b')");

        df()
            ->read(from_array(
                [['1' => 7, '2' => 2, '3' => 'c']],
                schema(int_schema('1'), int_schema('2'), string_schema('3')),
            ))
            ->write(
                to_clickhouse_table($this->client, 'update_number_name')
                    ->withOperation(Operation::UPDATE)
                    ->withUpdateOptions(clickhouse_update_options(['1', '2'])),
            )
            ->run();

        static::assertSame(
            [['1' => 7, '2' => 1, '3' => 'a'], ['1' => 7, '2' => 2, '3' => 'c']],
            $this->client->fetchAll('SELECT * FROM update_number_name ORDER BY `2`'),
        );
    }

    #[DataProviderExternal(TransportsContext::class, 'transports')]
    public function test_update_by_two_keys(string $transport): void
    {
        $this->client = $this->client($transport);
        $this->createTable('update_two', 'id UInt32, country LowCardinality(Nullable(String)), price Decimal(18, 2)');
        $this->client->execute(
            "INSERT INTO update_two VALUES (1, 'PL', 1), (1, 'DE', 2), (2, 'PL', 3), (2, 'DE', 4), (1, NULL, 5)",
        );

        to_clickhouse_table($this->client, 'update_two')
            ->withOperation(Operation::UPDATE)
            ->withUpdateOptions(clickhouse_update_options(['id', 'country']))
            ->load(
                array_to_rows(
                    [
                        ['id' => 1, 'country' => 'DE', 'price' => '20.5'],
                        ['id' => 2, 'country' => 'PL', 'price' => '30.5'],
                    ],
                    schema(int_schema('id'), string_schema('country'), Definitions::of('price', type_numeric_string())),
                ),
                flow_context()->backend(),
            );

        static::assertSame(
            [
                ['id' => 1, 'country' => 'DE', 'p' => '20.5'],
                ['id' => 1, 'country' => 'PL', 'p' => '1'],
                ['id' => 1, 'country' => null, 'p' => '5'],
                ['id' => 2, 'country' => 'DE', 'p' => '4'],
                ['id' => 2, 'country' => 'PL', 'p' => '30.5'],
            ],
            $this->client->fetchAll(
                'SELECT id, country, toString(price) AS p FROM update_two ORDER BY id, country NULLS LAST',
            ),
        );
    }

    #[DataProviderExternal(TransportsContext::class, 'transports')]
    public function test_the_last_row_of_a_key_wins(string $transport): void
    {
        $this->client = $this->client($transport);
        $this->createTable('update_last', 'price Decimal(18, 2), v String');
        $this->client->execute("INSERT INTO update_last VALUES (1.5, 'before'), (2, 'other')");

        df()
            ->read(from_array(
                [
                    ['price' => '1.5', 'v' => 'first'],
                    ['price' => '1.50', 'v' => 'second'],
                    ['price' => '1.5', 'v' => 'third'],
                    ['price' => '1.500', 'v' => 'last'],
                    ['price' => '7', 'v' => 'no row'],
                ],
                schema(Definitions::of('price', type_numeric_string()), string_schema('v')),
            ))
            ->batchSize(3)
            ->write(
                to_clickhouse_table($this->client, 'update_last')
                    ->withOperation(Operation::UPDATE)
                    ->withUpdateOptions(clickhouse_update_options(['price'])),
            )
            ->run();

        static::assertSame(
            [['v' => 'last'], ['v' => 'other']],
            $this->client->fetchAll('SELECT v FROM update_last ORDER BY price'),
        );
    }

    #[DataProviderExternal(TransportsContext::class, 'transports')]
    public function test_the_last_row_of_a_key_wins_across_the_statements_of_one_load(string $transport): void
    {
        $this->client = $this->client($transport);
        $this->createTable('update_split', 'id UInt32, v String');
        $this->client->execute("INSERT INTO update_split VALUES (1, 'before'), (2, 'before')");

        to_clickhouse_table($this->client, 'update_split')
            ->withOperation(Operation::UPDATE)
            ->withUpdateOptions(clickhouse_update_options(['id']))
            ->load(
                array_to_rows(
                    [
                        ['id' => 1, 'v' => str_repeat('a', 100_000)],
                        ['id' => 2, 'v' => str_repeat('b', 100_000)],
                        ['id' => 1, 'v' => 'last'],
                    ],
                    schema(int_schema('id'), string_schema('v')),
                ),
                flow_context()->backend(),
            );

        static::assertSame(
            [['id' => 1, 'v' => 'last'], ['id' => 2, 'v' => str_repeat('b', 100_000)]],
            $this->client->fetchAll('SELECT * FROM update_split ORDER BY id'),
        );
        static::assertSame(
            $transport === 'curl' ? 2 : 1,
            $this->client->fetchScalarInt(
                "SELECT count() FROM system.mutations WHERE database = currentDatabase() AND table = 'update_split'",
            ),
        );
    }

    #[DataProviderExternal(TransportsContext::class, 'transports')]
    public function test_more_rows_than_one_statement_can_hold(string $transport): void
    {
        $this->client = $this->client($transport);
        $this->createTable('update_many', 'id UInt32, v String');
        $this->client->execute("INSERT INTO update_many SELECT number, 'before' FROM numbers(5002)");

        to_clickhouse_table($this->client, 'update_many')
            ->withOperation(Operation::UPDATE)
            ->withUpdateOptions(clickhouse_update_options(['id']))
            ->load(
                array_to_rows(
                    array_map(
                        static fn(int $id): array => ['id' => $id, 'v' => $id . str_repeat('a', 100)],
                        range(1, 5_000),
                    ),
                    schema(int_schema('id'), string_schema('v')),
                ),
                flow_context()->backend(),
            );

        static::assertSame(
            5_000,
            $this->client->fetchScalarInt(
                "SELECT count() FROM update_many WHERE v = concat(toString(id), repeat('a', 100))",
            ),
        );
        static::assertSame(
            [['id' => 0], ['id' => 5_001]],
            $this->client->fetchAll("SELECT id FROM update_many WHERE v = 'before' ORDER BY id"),
        );
        static::assertSame(
            $transport === 'curl' ? 5 : 1,
            $this->client->fetchScalarInt(
                "SELECT count() FROM system.mutations WHERE database = currentDatabase() AND table = 'update_many'",
            ),
        );
    }

    #[DataProviderExternal(TransportsContext::class, 'transports')]
    public function test_a_lightweight_update_of_a_table_without_its_settings(string $transport): void
    {
        $this->client = $this->client($transport);
        $this->createTable('update_plain', 'id UInt32, v String');
        $this->client->execute("INSERT INTO update_plain VALUES (1, 'a')");

        $this->expectException(RuntimeException::class);
        $this->expectExceptionMessageIs(
            'A lightweight update needs a table with the settings enable_block_number_column = 1 and enable_block_offset_column = 1 (code 48). Create "update_plain" with them, or use Operation::UPDATE.',
        );

        to_clickhouse_table($this->client, 'update_plain')
            ->withOperation(Operation::LIGHTWEIGHT_UPDATE)
            ->withUpdateOptions(clickhouse_update_options(['id']))
            ->load(
                array_to_rows([['id' => 1, 'v' => 'b']], schema(int_schema('id'), string_schema('v'))),
                flow_context()->backend(),
            );
    }

    #[DataProviderExternal(TransportsContext::class, 'transports')]
    public function test_a_column_of_the_sorting_key(string $transport): void
    {
        $this->client = $this->client($transport);
        $this->tables[] = 'update_sorted';
        $this->client->execute('DROP TABLE IF EXISTS update_sorted');
        $this->client->execute('CREATE TABLE update_sorted (id UInt32, v String) ENGINE = MergeTree ORDER BY v');
        $this->client->execute("INSERT INTO update_sorted VALUES (1, 'a')");

        try {
            to_clickhouse_table($this->client, 'update_sorted')
                ->withOperation(Operation::UPDATE)
                ->withUpdateOptions(clickhouse_update_options(['id']))
                ->load(
                    array_to_rows([['id' => 1, 'v' => 'b']], schema(int_schema('id'), string_schema('v'))),
                    flow_context()->backend(),
                );
            static::fail('The server changed a column of the sorting key.');
        } catch (RuntimeException $e) {
            static::assertSame(
                'Cannot update column "v" of ClickHouse table "update_sorted": it is part of the sorting or partition key (code 420). Delete the rows by key and insert them again.',
                $e->getMessage(),
            );
            static::assertInstanceOf(QueryException::class, $e->getPrevious());
        }

        static::assertSame('a', $this->client->fetchScalarString('SELECT v FROM update_sorted'));
    }
}
