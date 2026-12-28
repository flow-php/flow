<?php

declare(strict_types=1);

namespace Flow\ETL\Adapter\ClickHouse\Tests\Integration\IO\Extractor;

use DateInterval;
use DateTimeImmutable;
use Flow\ClickHouse\Exception\QueryException;
use Flow\ClickHouse\Tests\Context\TransportsContext;
use Flow\ETL\Adapter\ClickHouse\Tests\Integration\ClickHouseTestCase;
use Flow\ETL\Adapter\ClickHouse\Values\Schema\ClickHouseMetadata;
use Flow\ETL\Foundation\Exception\SchemaMismatchException;
use Flow\ETL\Values\Schema\Definitions;
use Flow\Types\Value\Uuid;
use Generator;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\Attributes\DataProviderExternal;

use function array_column;
use function array_keys;
use function array_map;
use function array_values;
use function bin2hex;
use function Flow\ClickHouse\DSL\clickhouse_table_options;
use function Flow\ETL\Adapter\ClickHouse\from_clickhouse_stream;
use function Flow\ETL\Adapter\ClickHouse\to_clickhouse_schema_table;
use function Flow\ETL\DSL\df;
use function Flow\ETL\DSL\flow_context;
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
use function implode;
use function iterator_to_array;
use function random_bytes;
use function range;

use const INF;
use const NAN;

final class ClickHouseStreamExtractorTest extends ClickHouseTestCase
{
    /**
     * @return Generator<string, list<mixed>>
     */
    public static function batch_sizes(): Generator
    {
        yield from TransportsContext::withCases([[1], [100]]);
    }

    #[DataProviderExternal(TransportsContext::class, 'transports')]
    public function test_a_failure_after_rows_leaves_run(string $transport): void
    {
        $this->client = $this->client($transport);
        $this->expectException(QueryException::class);
        $this->expectExceptionMessageMatches('/^ClickHouse stopped the query after [1-9]\d* rows \(code 395\)/');

        df()->read(from_clickhouse_stream(
            $this->client,
            "SELECT repeat('x', 1000) AS text, throwIf(number = 4500) AS failed FROM numbers(5000) SETTINGS max_block_size = 100",
        ))->run();
    }

    #[DataProviderExternal(TransportsContext::class, 'transports')]
    public function test_a_maximum_leaves_a_long_query(string $transport): void
    {
        $this->client = $this->client($transport);
        self::assertExtractedRowsCount(
            5,
            from_clickhouse_stream($this->client, 'SELECT number FROM numbers(1000000000)')->withMaximum(5),
        );
    }

    #[DataProviderExternal(TransportsContext::class, 'transports')]
    public function test_a_query_that_changes_the_server_is_refused(string $transport): void
    {
        $this->client = $this->client($transport);
        $this->createTable('extractor_kept', 'id UInt8');

        try {
            df()->read(from_clickhouse_stream($this->client, 'DROP TABLE extractor_kept')->withSchema(schema(int_schema(
                'id',
            ))))->run();
            static::fail('The server ran the query.');
        } catch (QueryException $e) {
            static::assertStringContainsString('Cannot execute query in readonly mode', $e->getMessage());
        }

        static::assertSame(0, $this->client->fetchScalarInt('SELECT count() FROM extractor_kept'));
    }

    #[DataProviderExternal(TransportsContext::class, 'transports')]
    public function test_a_row_with_every_accepted_type(string $transport): void
    {
        $this->client = $this->client($transport);
        $time64 = new DateInterval('PT10H20M30S');
        $time64->f = 0.123456;
        $integer = '18446744073709551615';
        $uuid = '019d9293-793d-7036-918a-f19abffd545c';
        // name => ClickHouse type, inserted value, Flow type, extracted value
        $columns = [
            'int8' => ['Int8', -128, type_integer(), -128],
            'int16' => ['Int16', -32_768, type_integer(), -32_768],
            'int32' => ['Int32', -2_147_483_648, type_integer(), -2_147_483_648],
            'int64' => ['Int64', -9_223_372_036_854_775_807, type_integer(), -9_223_372_036_854_775_807],
            'int128' => ['Int128', '-' . $integer . '0', type_numeric_string(), '-' . $integer . '0'],
            'int256' => ['Int256', '-' . $integer . '0', type_numeric_string(), '-' . $integer . '0'],
            'uint8' => ['UInt8', 255, type_integer(), 255],
            'uint16' => ['UInt16', 65_535, type_integer(), 65_535],
            'uint32' => ['UInt32', 4_294_967_295, type_integer(), 4_294_967_295],
            'uint64' => ['UInt64', $integer, type_numeric_string(), $integer],
            'uint128' => ['UInt128', $integer . '0', type_numeric_string(), $integer . '0'],
            'uint256' => ['UInt256', $integer . '0', type_numeric_string(), $integer . '0'],
            'decimal' => ['Decimal(18, 2)', '1234.56', type_numeric_string(), '1234.56'],
            'float32' => ['Float32', 1.5, type_float(), 1.5],
            'float64' => ['Float64', 0.1, type_float(), 0.1],
            'infinite' => ['Float64', '-inf', type_float(), -INF],
            'nan' => ['Float64', 'nan', type_float(), NAN],
            'bool' => ['Bool', true, type_boolean(), true],
            'string' => ['String', "a\t\"ż\"\n", type_string(), "a\t\"ż\"\n"],
            'fixed_string' => ['FixedString(3)', 'ab', type_string(), "ab\0"],
            'enum8' => ["Enum8('a' = 1, 'b, c)' = 2)", 'b, c)', type_string(), 'b, c)'],
            'enum16' => ["Enum16('a' = 1000)", 'a', type_string(), 'a'],
            'ipv4' => ['IPv4', '127.0.0.1', type_string(), '127.0.0.1'],
            'ipv6' => ['IPv6', '2001:db8::1', type_string(), '2001:db8::1'],
            'uuid' => ['UUID', $uuid, type_uuid(), new Uuid($uuid)],
            'date' => ['Date', '2026-07-15', type_date(), new DateTimeImmutable('2026-07-15 UTC')],
            'date32' => ['Date32', '1900-01-01', type_date(), new DateTimeImmutable('1900-01-01 UTC')],
            'date_time' => [
                'DateTime',
                '2026-07-15T10:34:56Z',
                type_datetime(),
                new DateTimeImmutable('2026-07-15 10:34:56 UTC'),
            ],
            'date_time_zone' => [
                "DateTime('Asia/Tokyo')",
                '2026-07-15T10:34:56Z',
                type_datetime('Asia/Tokyo'),
                new DateTimeImmutable('2026-07-15 19:34:56 Asia/Tokyo'),
            ],
            'date_time64' => [
                "DateTime64(6, 'Europe/Warsaw')",
                '2026-07-15T10:34:56.123456Z',
                type_datetime('Europe/Warsaw'),
                new DateTimeImmutable('2026-07-15 12:34:56.123456 Europe/Warsaw'),
            ],
            'time' => ['Time', '10:20:30', type_time(), new DateInterval('PT10H20M30S')],
            'time64' => ['Time64(6)', '10:20:30.123456', type_time(), $time64],
            'array' => [
                'Array(Nullable(UInt64))',
                ['1', null, $integer],
                type_list(type_optional(type_numeric_string())),
                ['1', null, $integer],
            ],
            'map' => [
                'Map(String, Decimal(18, 2))',
                ['a' => '1.5', '01' => '2.25'],
                type_map(type_string(), type_numeric_string()),
                ['a' => '1.5', '01' => '2.25'],
            ],
            'map_int' => [
                'Map(UInt8, Bool)',
                [1 => true, 2 => false],
                type_map(type_integer(), type_boolean()),
                [1 => true, 2 => false],
            ],
            'tuple' => [
                'Tuple(a UInt8, `b c` Nullable(String))',
                ['a' => 1, 'b c' => null],
                type_structure(['a' => type_integer(), 'b c' => type_optional(type_string())]),
                ['a' => 1, 'b c' => null],
            ],
            'aggregate' => ['SimpleAggregateFunction(sum, UInt64)', '7', type_numeric_string(), '7'],
            'low_cardinality' => ['LowCardinality(String)', 'low', type_string(), 'low'],
            'null_low' => ['LowCardinality(Nullable(String))', null, type_optional(type_string()), null],
            'null_string' => ['Nullable(String)', null, type_optional(type_string()), null],
            'null_date_time' => ['Nullable(DateTime)', null, type_optional(type_datetime()), null],
            'null_decimal' => ['Nullable(Decimal(18, 2))', null, type_optional(type_numeric_string()), null],
            'empty_array' => ['Array(String)', [], type_list(type_string()), []],
            'empty_map' => ['Map(String, String)', [], type_map(type_string(), type_string()), []],
        ];

        if ($transport === 'extension') {
            unset(
                $columns['int256'],
                $columns['uint256'],
                $columns['infinite'],
                $columns['nan'],
                $columns['map'],
                $columns['map_int'],
            );
        }

        $names = array_keys($columns);
        $this->createTable('extractor_types', implode(', ', array_map(
            static fn(string $name, array $column): string => "{$name} {$column[0]}",
            $names,
            $columns,
        )));
        $this->client->insert('extractor_types', $names, [array_values(array_column($columns, 1))]);
        $extractor = from_clickhouse_stream($this->client, 'SELECT * FROM extractor_types');
        $metadata = [
            'int8' => ClickHouseMetadata::type('Int8'),
            'int16' => ClickHouseMetadata::type('Int16'),
            'int32' => ClickHouseMetadata::type('Int32'),
            'int128' => ClickHouseMetadata::type('Int128'),
            'int256' => ClickHouseMetadata::type('Int256'),
            'uint8' => ClickHouseMetadata::type('UInt8'),
            'uint16' => ClickHouseMetadata::type('UInt16'),
            'uint32' => ClickHouseMetadata::type('UInt32'),
            'uint64' => ClickHouseMetadata::type('UInt64'),
            'uint128' => ClickHouseMetadata::type('UInt128'),
            'uint256' => ClickHouseMetadata::type('UInt256'),
            'decimal' => ClickHouseMetadata::precision(18)->merge(ClickHouseMetadata::scale(2)),
            'float32' => ClickHouseMetadata::type('Float32'),
            'fixed_string' => ClickHouseMetadata::type('FixedString(3)'),
            'enum8' => ClickHouseMetadata::type("Enum8('a' = 1, 'b, c)' = 2)"),
            'enum16' => ClickHouseMetadata::type("Enum16('a' = 1000)"),
            'ipv4' => ClickHouseMetadata::type('IPv4'),
            'ipv6' => ClickHouseMetadata::type('IPv6'),
            'date' => ClickHouseMetadata::type('Date'),
            'date_time' => ClickHouseMetadata::type('DateTime'),
            'date_time_zone' => ClickHouseMetadata::type("DateTime('Asia/Tokyo')"),
            'time' => ClickHouseMetadata::type('Time'),
            'array' => ClickHouseMetadata::type('Array(Nullable(UInt64))'),
            'map' => ClickHouseMetadata::type('Map(String, Decimal(18, 2))'),
            'map_int' => ClickHouseMetadata::type('Map(UInt8, Bool)'),
            'tuple' => ClickHouseMetadata::type('Tuple(a UInt8, `b c` Nullable(String))'),
            'aggregate' => ClickHouseMetadata::type('SimpleAggregateFunction(sum, UInt64)'),
            'low_cardinality' => ClickHouseMetadata::type('LowCardinality(String)'),
            'null_low' => ClickHouseMetadata::type('LowCardinality(Nullable(String))'),
            'null_date_time' => ClickHouseMetadata::type('Nullable(DateTime)'),
            'null_decimal' => ClickHouseMetadata::precision(18)->merge(ClickHouseMetadata::scale(2)),
        ];

        static::assertEquals(
            schema(...array_map(
                static fn(string $name, array $column) => Definitions::of(
                    $name,
                    $column[2],
                    metadata: $metadata[$name] ?? null,
                ),
                $names,
                $columns,
            )),
            $extractor->schema(),
        );

        $row = df()->read($extractor)->fetch()->toArray()[0];

        if ($transport === 'curl') {
            static::assertNan($row['nan']);
        }

        static::assertEquals([...array_map(static fn(array $column): mixed => $column[3], $columns), 'nan' => null], [
            ...$row,
            'nan' => null,
        ]);
    }

    #[DataProvider('batch_sizes')]
    public function test_a_map_with_text_keys_that_are_whole_numbers(string $transport, int $batchSize): void
    {
        $this->client = $this->client($transport);

        static::assertSame(
            [['counts' => ['a' => 2]], ['counts' => [3 => 3]], ['counts' => [-1 => 4]]],
            df()
                ->read(
                    from_clickhouse_stream(
                        $this->client,
                        "SELECT map(multiIf(number = 3, '3', number = 4, '-1', 'a'), number) AS counts FROM numbers(10)",
                    )
                        ->withSchema(schema(Definitions::of('counts', type_map(type_string(), type_integer()))))
                        ->withBatchSize($batchSize),
                )
                ->offset(2)
                ->limit(3)
                ->fetch()
                ->toArray(),
        );
    }

    #[DataProviderExternal(TransportsContext::class, 'transports')]
    public function test_a_wrong_value_of_a_map_whose_integer_key_is_accepted(string $transport): void
    {
        $this->client = $this->client($transport);
        $this->expectException(SchemaMismatchException::class);
        $this->expectExceptionMessageIsOrContains('column "counts" (row 0)');

        df()->read(from_clickhouse_stream(
            $this->client,
            "SELECT map('1', 'a') AS counts",
        )->withSchema(schema(Definitions::of('counts', type_map(type_integer(), type_integer())))))->run();
    }

    #[DataProviderExternal(TransportsContext::class, 'transports')]
    public function test_another_value_that_does_not_match_the_schema(string $transport): void
    {
        $this->client = $this->client($transport);
        $this->expectException(SchemaMismatchException::class);
        $this->expectExceptionMessageIsOrContains('column "name" (row 0)');

        df()->read(from_clickhouse_stream(
            $this->client,
            "SELECT map('1', 1) AS counts, 'a' AS name",
        )->withSchema(schema(
            Definitions::of('counts', type_map(type_integer(), type_integer())),
            int_schema('name'),
        )))->run();
    }

    #[DataProviderExternal(TransportsContext::class, 'transports')]
    public function test_a_read_describes_the_query_one_time(string $transport): void
    {
        $column = 'described_' . bin2hex(random_bytes(4));

        static::assertSame(
            10,
            df()
                ->read(from_clickhouse_stream(
                    $this->client($transport),
                    "SELECT number AS id, toString(number) AS {$column} FROM numbers(10)",
                ))
                ->count(),
        );

        $this->client->execute('SYSTEM FLUSH LOGS');

        static::assertSame(1, $this->client->fetchScalarInt(
            "SELECT count() FROM system.query_log WHERE type = 'QueryFinish' AND query_kind = 'Describe' AND position(query, {column:String}) > 0 AND position(query, 'EXPLAIN ESTIMATE') = 0",
            ['column' => $column],
        ));
    }

    #[DataProviderExternal(TransportsContext::class, 'transports')]
    public function test_batches(string $transport): void
    {
        $this->client = $this->client($transport);
        $sizes = [];

        foreach (self::extracted(
            from_clickhouse_stream($this->client, 'SELECT number FROM numbers(25)')->withBatchSize(10),
            flow_context()->backend(),
        ) as $batch) {
            $sizes[] = $batch->count();
        }

        static::assertSame([10, 10, 5], $sizes);
    }

    #[DataProviderExternal(TransportsContext::class, 'transports')]
    public function test_no_rows_have_a_schema_and_no_batch(string $transport): void
    {
        $this->client = $this->client($transport);
        $extractor = from_clickhouse_stream(
            $this->client,
            "SELECT toUInt32(number) AS id, 'x' AS name FROM numbers(25) WHERE number > 100",
        );

        static::assertEquals(
            schema(int_schema('id', metadata: ClickHouseMetadata::type('UInt32')), string_schema('name')),
            $extractor->schema(),
        );
        static::assertSame([], iterator_to_array(self::extracted($extractor, flow_context()->backend())));
    }

    #[DataProviderExternal(TransportsContext::class, 'transports')]
    public function test_a_table_from_the_schema_of_a_query(string $transport): void
    {
        $this->client = $this->client($transport);
        $this->createTable('extractor_source', 'id UInt64');

        static::assertSame(
            'UInt64',
            to_clickhouse_schema_table(
                from_clickhouse_stream($this->client, 'SELECT id FROM extractor_source')->schema(),
                'copy',
                options: clickhouse_table_options(orderBy: ['id']),
            )->columns[0]->type,
        );
    }

    #[DataProviderExternal(TransportsContext::class, 'transports')]
    public function test_parameters(string $transport): void
    {
        $this->client = $this->client($transport);
        static::assertSame(
            range(22, 25),
            array_column(
                df()
                    ->read(from_clickhouse_stream(
                        $this->client,
                        'SELECT toUInt32(number) AS id FROM numbers(26) WHERE number > {min:UInt64} ORDER BY id',
                        ['min' => 21],
                    ))
                    ->fetch()
                    ->toArray(),
                'id',
            ),
        );
    }
}
