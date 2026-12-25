<?php

declare(strict_types=1);

namespace Flow\ETL\Adapter\ClickHouse\Tests\Integration\IO\Loader;

use DateInterval;
use DateTimeImmutable;
use Flow\ClickHouse\Exception\QueryException;
use Flow\ClickHouse\Tests\Context\TransportsContext;
use Flow\ETL\Adapter\ClickHouse\Tests\Integration\ClickHouseTestCase;
use Flow\ETL\Foundation\Exception\InvalidArgumentException;
use Flow\ETL\Values\Schema\Definitions;
use Flow\Types\Type;
use Generator;
use InvalidArgumentException as NativeInvalidArgumentException;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\Attributes\DataProviderExternal;

use function array_map;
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
use function Flow\Types\DSL\type_integer;
use function Flow\Types\DSL\type_list;
use function Flow\Types\DSL\type_numeric_string;
use function Flow\Types\DSL\type_string;
use function Flow\Types\DSL\type_structure;
use function Flow\Types\DSL\type_time;
use function range;

final class ClickHouseLoaderTest extends ClickHouseTestCase
{
    /**
     * @return Generator<string, list<mixed>>
     */
    public static function refused_values(): Generator
    {
        $day = new DateTimeImmutable('2300-01-01 UTC');
        $time = new DateInterval('PT10H');
        $time->f = 0.5;

        yield from TransportsContext::withCases([
            'null' => ['UInt8', type_integer(), null, 'code 349'],
            'text for a number' => ['UInt64', type_string(), 'abc', 'abc'],
            'number above the range' => ['UInt8', type_integer(), 256, 'code 6'],
            'too many fraction digits' => ['Decimal(18, 2)', type_numeric_string(), '1.239', '1.239'],
            'boolean for a decimal' => ['Decimal(18, 2)', type_boolean(), true, 'Decimal(18, 2): true'],
            'date above the range' => ['Date', type_date(), $day, 'code 321'],
            'datetime above the range' => ['DateTime', type_datetime(), $day, 'code 321'],
            'date in a list' => ['Array(Date)', type_list(type_date()), [$day], 'code 321'],
            'missing tuple field' => [
                'Tuple(a UInt8, b String)',
                type_structure(['a' => type_integer()]),
                ['a' => 1],
                "doesn't contain tuple element b",
            ],
            'time with a fraction' => ['Time', type_time(), $time, 'code 27'],
            'time for a number' => ['Int64', type_time(), new DateInterval('PT10H'), '10:00:00'],
        ]);
    }

    #[DataProviderExternal(TransportsContext::class, 'transports')]
    public function test_a_column_with_a_number_as_its_name(string $transport): void
    {
        $this->client = $this->client($transport);
        $this->createTable('loader_number_name', '`1` UInt32, `2` String');

        df()
            ->read(from_array([['1' => 7, '2' => 'a']], schema(int_schema('1'), string_schema('2'))))
            ->write(to_clickhouse_table($this->client, 'loader_number_name'))
            ->run();

        static::assertSame([['1' => 7, '2' => 'a']], $this->client->fetchAll('SELECT * FROM loader_number_name'));
    }

    #[DataProviderExternal(TransportsContext::class, 'transports')]
    public function test_a_column_that_the_rows_do_not_have_gets_its_default(string $transport): void
    {
        $this->client = $this->client($transport);
        $this->createTable('loader_defaults', "id UInt32, state String DEFAULT 'new', name String");

        df()
            ->read(from_array([['name' => 'a', 'id' => 1]], schema(string_schema('name'), int_schema('id'))))
            ->write(to_clickhouse_table($this->client, 'loader_defaults'))
            ->run();

        static::assertSame(
            [['id' => 1, 'state' => 'new', 'name' => 'a']],
            $this->client->fetchAll('SELECT * FROM loader_defaults'),
        );
    }

    /**
     * @param Type<mixed> $type
     */
    #[DataProvider('refused_values')]
    public function test_a_refused_value_leaves_no_row_of_the_batch(
        string $transport,
        string $column,
        Type $type,
        mixed $value,
        string $reason,
    ): void {
        $this->client = $this->client($transport);
        $this->createTable('loader_refused', "id UInt32, v {$column}");
        $refused = null;

        try {
            to_clickhouse_table($this->client, 'loader_refused')->load(
                array_to_rows(
                    [['id' => 1, 'v' => $value], ['id' => 2, 'v' => $value]],
                    schema(int_schema('id'), Definitions::of('v', $type, nullable: true)),
                ),
                flow_context()->backend(),
            );
        } catch (QueryException $refused) {
            static::assertStringContainsString(
                $transport === 'extension' ? 'Column "v"' : $reason,
                $refused->getMessage(),
            );
        }

        static::assertNotNull(
            $refused,
            'The server stored: ' . $this->client->fetchScalarString('SELECT toString(any(v)) FROM loader_refused'),
        );
        static::assertSame(0, $this->client->fetchScalarInt('SELECT count() FROM loader_refused'));
    }

    #[DataProviderExternal(TransportsContext::class, 'transports')]
    public function test_the_documented_changes_of_a_value(string $transport): void
    {
        $this->client = $this->client($transport);
        $this->createTable(
            'loader_changed',
            'at DateTime, at3 DateTime64(3), from_time Time64(3), flag UInt8, ratio Float64',
        );
        $time = new DateInterval('PT10H20M30S');
        $time->f = 0.123956;
        $instant = new DateTimeImmutable('2026-07-15 10:34:56.123956 UTC');

        to_clickhouse_table($this->client, 'loader_changed')->load(
            array_to_rows(
                [['at' => $instant, 'at3' => $instant, 'from_time' => $time, 'flag' => true, 'ratio' => true]],
                schema(
                    Definitions::of('at', type_datetime()),
                    Definitions::of('at3', type_datetime()),
                    Definitions::of('from_time', type_time()),
                    Definitions::of('flag', type_boolean()),
                    Definitions::of('ratio', type_boolean()),
                ),
            ),
            flow_context()->backend(),
        );

        static::assertSame(
            [
                'at' => '2026-07-15T10:34:56Z',
                'at3' => '2026-07-15T10:34:56.123Z',
                'from_time' => '10:20:30.123',
                'flag' => 1,
                'ratio' => 1.0,
            ],
            $this->client->fetchSingle('SELECT * FROM loader_changed'),
        );
    }

    #[DataProviderExternal(TransportsContext::class, 'transports')]
    public function test_a_table_in_another_database(string $transport): void
    {
        $this->client = $this->client($transport);
        $this->client->execute('CREATE DATABASE IF NOT EXISTS loader_other');

        try {
            $this->client->execute(
                'CREATE OR REPLACE TABLE loader_other.events (id UInt32) ENGINE = MergeTree ORDER BY id',
            );

            to_clickhouse_table($this->client, 'loader_other.events')->load(array_to_rows([[
                'id' => 7,
            ]], schema(int_schema('id'))), flow_context()->backend());

            static::assertSame(7, $this->client->fetchScalarInt('SELECT id FROM loader_other.events'));
        } finally {
            $this->client->execute('DROP DATABASE loader_other');
        }
    }

    #[DataProviderExternal(TransportsContext::class, 'transports')]
    public function test_a_year_below_1_is_refused_before_the_request(string $transport): void
    {
        $this->client = $this->client($transport);
        $this->createTable('loader_year', 'at DateTime64(6)');

        try {
            to_clickhouse_table($this->client, 'loader_year')->load(array_to_rows([[
                'at' => new DateTimeImmutable('0000-06-01 UTC'),
            ]], schema(Definitions::of('at', type_datetime()))), flow_context()->backend());
            static::fail('The year 0 was accepted.');
        } catch (InvalidArgumentException $e) {
            static::assertStringContainsString('0000-06-01 00:00:00 UTC', $e->getMessage());
        }

        static::assertSame(0, $this->client->fetchScalarInt('SELECT count() FROM loader_year'));
    }

    #[DataProviderExternal(TransportsContext::class, 'transports')]
    public function test_all_batches_are_in_the_table(string $transport): void
    {
        $this->client = $this->client($transport);
        $this->createTable('loader_batches', 'id UInt32, name String');

        df()
            ->read(from_array(
                array_map(static fn(int $id): array => ['id' => $id, 'name' => "user {$id}"], range(1, 25)),
                schema(int_schema('id'), string_schema('name')),
            ))
            ->batchSize(10)
            ->write(to_clickhouse_table($this->client, 'loader_batches'))
            ->run();

        static::assertSame(
            array_map(static fn(int $id): array => ['id' => $id, 'name' => "user {$id}"], range(1, 25)),
            $this->client->fetchAll('SELECT * FROM loader_batches ORDER BY id'),
        );
    }

    #[DataProviderExternal(TransportsContext::class, 'transports')]
    public function test_an_unknown_column(string $transport): void
    {
        $this->client = $this->client($transport);
        $this->createTable('loader_unknown', 'id UInt32');

        $this->expectException(NativeInvalidArgumentException::class);
        $this->expectExceptionMessageIs('Table "loader_unknown" has no column "name". Its columns: id.');

        to_clickhouse_table($this->client, 'loader_unknown')->load(array_to_rows([[
            'name' => 'a',
        ]], schema(string_schema('name'))), flow_context()->backend());
    }

    #[DataProviderExternal(TransportsContext::class, 'transports')]
    public function test_an_unknown_table(string $transport): void
    {
        $this->client = $this->client($transport);
        $this->expectException(QueryException::class);
        $this->expectExceptionMessageIsOrContains('loader_missing');

        to_clickhouse_table($this->client, 'loader_missing')->load(array_to_rows([[
            'name' => 'a',
        ]], schema(string_schema('name'))), flow_context()->backend());
    }
}
