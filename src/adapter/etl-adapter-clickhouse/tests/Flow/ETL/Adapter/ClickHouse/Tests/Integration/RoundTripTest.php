<?php

declare(strict_types=1);

namespace Flow\ETL\Adapter\ClickHouse\Tests\Integration;

use DateInterval;
use DateTimeImmutable;
use Flow\ClickHouse\Tests\Context\TransportsContext;
use Flow\ETL\Adapter\ClickHouse\IO\Loader\Operation;
use Flow\ETL\Adapter\ClickHouse\Values\Schema\ClickHouseMetadata;
use Flow\ETL\Tests\Fixtures\Enum\BackedIntEnum;
use Flow\ETL\Values\Schema\Definitions;
use Flow\Types\Type;
use PHPUnit\Framework\Attributes\DataProviderExternal;
use PropertyHookType;

use function array_fill_keys;
use function array_keys;
use function array_map;
use function Flow\ETL\Adapter\ClickHouse\clickhouse_update_options;
use function Flow\ETL\Adapter\ClickHouse\from_clickhouse_stream;
use function Flow\ETL\Adapter\ClickHouse\to_clickhouse_table;
use function Flow\ETL\DSL\array_to_rows;
use function Flow\ETL\DSL\df;
use function Flow\ETL\DSL\from_rows;
use function Flow\ETL\DSL\int_schema;
use function Flow\ETL\DSL\schema;
use function Flow\Types\DSL\type_boolean;
use function Flow\Types\DSL\type_date;
use function Flow\Types\DSL\type_datetime;
use function Flow\Types\DSL\type_enum;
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

use const INF;
use const NAN;
use const PHP_INT_MIN;

final class RoundTripTest extends ClickHouseTestCase
{
    #[DataProviderExternal(TransportsContext::class, 'transports')]
    public function test_every_accepted_type(string $transport): void
    {
        $this->client = $this->client($transport);
        $instant = new DateTimeImmutable('2026-10-25 01:30:00.123456 UTC');
        $time = new DateInterval('PT23H59M59S');
        $time->f = 0.123456;
        $text = "it's\t\"a\"\n\\ 🐘";
        /** @var array<string, array{column: string, type: Type<mixed>, value: mixed}> $columns */
        $columns = [
            'int8' => ['column' => 'Int8', 'type' => type_integer(), 'value' => -128],
            'int16' => ['column' => 'Int16', 'type' => type_integer(), 'value' => -32_768],
            'int32' => ['column' => 'Int32', 'type' => type_integer(), 'value' => -2_147_483_648],
            'int64' => ['column' => 'Int64', 'type' => type_integer(), 'value' => PHP_INT_MIN],
            'int128' => [
                'column' => 'Int128',
                'type' => type_numeric_string(),
                'value' => '-170141183460469231731687303715884105728',
            ],
            'int256' => [
                'column' => 'Int256',
                'type' => type_numeric_string(),
                'value' => '57896044618658097711785492504343953926634992332820282019728792003956564819967',
            ],
            'uint8' => ['column' => 'UInt8', 'type' => type_integer(), 'value' => 255],
            'uint16' => ['column' => 'UInt16', 'type' => type_integer(), 'value' => 65_535],
            'uint32' => ['column' => 'UInt32', 'type' => type_integer(), 'value' => 4_294_967_295],
            'uint64' => ['column' => 'UInt64', 'type' => type_numeric_string(), 'value' => '18446744073709551615'],
            'uint128' => [
                'column' => 'UInt128',
                'type' => type_numeric_string(),
                'value' => '340282366920938463463374607431768211455',
            ],
            'uint256' => [
                'column' => 'UInt256',
                'type' => type_numeric_string(),
                'value' => '115792089237316195423570985008687907853269984665640564039457584007913129639935',
            ],
            'decimal' => [
                'column' => 'Decimal(38, 10)',
                'type' => type_numeric_string(),
                'value' => '9999999999999999999999999999.9999999999',
            ],
            'float32' => ['column' => 'Float32', 'type' => type_float(), 'value' => 1.5],
            'float64' => ['column' => 'Float64', 'type' => type_float(), 'value' => 0.1 + 0.2],
            'infinite' => ['column' => 'Float64', 'type' => type_float(), 'value' => INF],
            'negative_infinite' => ['column' => 'Float32', 'type' => type_float(), 'value' => -INF],
            'bool' => ['column' => 'Bool', 'type' => type_boolean(), 'value' => false],
            'string' => ['column' => 'String', 'type' => type_string(), 'value' => $text],
            'fixed_string' => ['column' => 'FixedString(3)', 'type' => type_string(), 'value' => 'abc'],
            'enum8' => ['column' => "Enum8('a' = 1, 'b, c)' = 2)", 'type' => type_string(), 'value' => 'b, c)'],
            'enum16' => ['column' => "Enum16('a' = 1000)", 'type' => type_string(), 'value' => 'a'],
            'low_cardinality' => ['column' => 'LowCardinality(String)', 'type' => type_string(), 'value' => $text],
            'ipv4' => ['column' => 'IPv4', 'type' => type_string(), 'value' => '127.0.0.1'],
            'ipv6' => ['column' => 'IPv6', 'type' => type_string(), 'value' => '2001:db8::1'],
            'uuid' => ['column' => 'UUID', 'type' => type_uuid(), 'value' => '019d9293-793d-7036-918a-f19abffd545c'],
            'date' => ['column' => 'Date', 'type' => type_date(), 'value' => new DateTimeImmutable('2149-06-06 UTC')],
            'date32' => [
                'column' => 'Date32',
                'type' => type_date(),
                // the extension writes a Date32 from 1900 only
                'value' => new DateTimeImmutable($transport === 'extension' ? '1900-01-01 UTC' : '1850-01-02 UTC'),
            ],
            'date_time' => [
                'column' => 'DateTime',
                'type' => type_datetime(),
                'value' => new DateTimeImmutable('2106-02-07 06:28:15 UTC'),
            ],
            'date_time_zone' => [
                'column' => "DateTime('Asia/Tokyo')",
                'type' => type_datetime('Asia/Tokyo'),
                'value' => new DateTimeImmutable('2026-07-15 10:34:56 UTC'),
            ],
            'date_time64' => ['column' => 'DateTime64(6)', 'type' => type_datetime(), 'value' => $instant],
            'date_time64_zone' => [
                'column' => "DateTime64(6, 'Europe/Warsaw')",
                'type' => type_datetime('Europe/Warsaw'),
                'value' => $instant,
            ],
            'time' => ['column' => 'Time', 'type' => type_time(), 'value' => new DateInterval('PT10H20M30S')],
            'time64' => ['column' => 'Time64(6)', 'type' => type_time(), 'value' => $time],
            'aggregate' => ['column' => 'SimpleAggregateFunction(max, UInt32)', 'type' => type_integer(), 'value' => 7],
            'list' => [
                'column' => 'Array(Nullable(UInt64))',
                'type' => type_list(type_optional(type_numeric_string())),
                'value' => ['18446744073709551615', null],
            ],
            'empty_list' => ['column' => 'Array(String)', 'type' => type_list(type_string()), 'value' => []],
            'list_of_times' => ['column' => 'Array(Time64(6))', 'type' => type_list(type_time()), 'value' => [$time]],
            'map' => [
                'column' => 'Map(String, Float64)',
                'type' => type_map(type_string(), type_float()),
                'value' => ['a' => 1.0, 'b' => 0.1],
            ],
            'map_int' => [
                'column' => 'Map(UInt8, String)',
                'type' => type_map(type_integer(), type_string()),
                'value' => ['a', $text],
            ],
            'empty_map' => [
                'column' => 'Map(String, String)',
                'type' => type_map(type_string(), type_string()),
                'value' => [],
            ],
            'tuple' => [
                'column' => 'Tuple(a UInt8, at DateTime64(6), `b c` Nullable(String))',
                'type' => type_structure([
                    'a' => type_integer(),
                    'at' => type_datetime(),
                    'b c' => type_optional(type_string()),
                ]),
                'value' => ['a' => 1, 'at' => $instant, 'b c' => null],
            ],
        ];

        if ($transport === 'extension') {
            unset($columns['int256'], $columns['uint256'], $columns['infinite'], $columns['negative_infinite']);
        }

        $names = array_keys($columns);
        $this->createTable('round_trip', implode(', ', array_map(
            static fn(string $name, array $column): string => "{$name} {$column['column']}",
            $names,
            $columns,
        )));
        $rows = array_to_rows([array_map(
            static fn(array $column): mixed => $column['value'],
            $columns,
        )], schema(...array_map(static fn(string $name, array $column) => Definitions::of($name, $column['type']), $names, $columns)));

        df()->read(from_rows($rows))->write(to_clickhouse_table($this->client, 'round_trip'))->run();

        $extractor = from_clickhouse_stream($this->client, 'SELECT * FROM round_trip');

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
            'decimal' => ClickHouseMetadata::precision(38)->merge(ClickHouseMetadata::scale(10)),
            'float32' => ClickHouseMetadata::type('Float32'),
            'negative_infinite' => ClickHouseMetadata::type('Float32'),
            'fixed_string' => ClickHouseMetadata::type('FixedString(3)'),
            'enum8' => ClickHouseMetadata::type("Enum8('a' = 1, 'b, c)' = 2)"),
            'enum16' => ClickHouseMetadata::type("Enum16('a' = 1000)"),
            'low_cardinality' => ClickHouseMetadata::type('LowCardinality(String)'),
            'ipv4' => ClickHouseMetadata::type('IPv4'),
            'ipv6' => ClickHouseMetadata::type('IPv6'),
            'date' => ClickHouseMetadata::type('Date'),
            'date_time' => ClickHouseMetadata::type('DateTime'),
            'date_time_zone' => ClickHouseMetadata::type("DateTime('Asia/Tokyo')"),
            'date_time64' => ClickHouseMetadata::type('DateTime64(6)'),
            'time' => ClickHouseMetadata::type('Time'),
            'aggregate' => ClickHouseMetadata::type('SimpleAggregateFunction(max, UInt32)'),
            'list' => ClickHouseMetadata::type('Array(Nullable(UInt64))'),
            'map_int' => ClickHouseMetadata::type('Map(UInt8, String)'),
            'tuple' => ClickHouseMetadata::type('Tuple(a UInt8, at DateTime64(6), `b c` Nullable(String))'),
        ];

        static::assertEquals(
            schema(...array_map(
                static fn(string $name, array $column) => Definitions::of(
                    $name,
                    $column['type'],
                    metadata: $metadata[$name] ?? null,
                ),
                $names,
                $columns,
            )),
            $extractor->schema(),
        );
        static::assertEquals($rows->toArray(), df()->read($extractor)->fetch()->toArray());
    }

    #[DataProviderExternal(TransportsContext::class, 'transports')]
    public function test_a_backed_enum_is_read_back_as_its_case(string $transport): void
    {
        $this->client = $this->client($transport);
        $this->createTable(
            'round_trip_enum',
            "id UInt8, hook Enum8('get' = 1, 'set' = 2), number Int8, hooks Array(String)",
        );
        $schema = schema(
            int_schema('id'),
            Definitions::of('hook', type_enum(PropertyHookType::class)),
            Definitions::of('number', type_enum(BackedIntEnum::class)),
            Definitions::of('hooks', type_list(type_enum(PropertyHookType::class))),
        );
        $inserted = [
            'id' => 1,
            'hook' => PropertyHookType::Get,
            'number' => BackedIntEnum::two,
            'hooks' => [PropertyHookType::Get, PropertyHookType::Set],
        ];
        $updated = [
            'id' => 1,
            'hook' => PropertyHookType::Set,
            'number' => BackedIntEnum::three,
            'hooks' => [PropertyHookType::Set],
        ];
        $extractor = from_clickhouse_stream($this->client, 'SELECT * FROM round_trip_enum')->withSchema($schema);

        df()
            ->read(from_rows(array_to_rows([$inserted], $schema)))
            ->write(to_clickhouse_table($this->client, 'round_trip_enum'))
            ->run();

        static::assertSame([$inserted], df()->read($extractor)->fetch()->toArray());

        df()
            ->read(from_rows(array_to_rows([$updated], $schema)))
            ->write(
                to_clickhouse_table($this->client, 'round_trip_enum')
                    ->withOperation(Operation::UPDATE)
                    ->withUpdateOptions(clickhouse_update_options(['id'])),
            )
            ->run();

        static::assertSame([$updated], df()->read($extractor)->fetch()->toArray());
    }

    public function test_nan(): void
    {
        $this->createTable('round_trip_nan', 'nan Nullable(Float64)');

        df()
            ->read(from_rows(array_to_rows([['nan' => NAN]], schema(Definitions::of('nan', type_float())))))
            ->write(to_clickhouse_table($this->client, 'round_trip_nan'))
            ->run();

        static::assertNan(
            df()
                ->read(from_clickhouse_stream($this->client, 'SELECT * FROM round_trip_nan'))
                ->fetch()
                ->toArray()[0]['nan'],
        );
    }

    #[DataProviderExternal(TransportsContext::class, 'transports')]
    public function test_the_final_zeros_of_a_decimal(string $transport): void
    {
        $this->client = $this->client($transport);
        $this->createTable('round_trip_zeros', 'price Decimal(18, 4)');

        df()
            ->read(from_rows(array_to_rows([[
                'price' => '1.2300',
            ]], schema(Definitions::of('price', type_numeric_string())))))
            ->write(to_clickhouse_table($this->client, 'round_trip_zeros'))
            ->run();

        static::assertSame(
            [['price' => '1.23']],
            df()->read(from_clickhouse_stream($this->client, 'SELECT * FROM round_trip_zeros'))->fetch()->toArray(),
        );
    }

    #[DataProviderExternal(TransportsContext::class, 'transports')]
    public function test_nulls(string $transport): void
    {
        $this->client = $this->client($transport);
        $types = [
            'number' => ['column' => 'Nullable(UInt64)', 'type' => type_numeric_string()],
            'price' => ['column' => 'Nullable(Decimal(18, 2))', 'type' => type_numeric_string()],
            'ratio' => ['column' => 'Nullable(Float64)', 'type' => type_float()],
            'flag' => ['column' => 'Nullable(Bool)', 'type' => type_boolean()],
            'name' => ['column' => 'Nullable(String)', 'type' => type_string()],
            'low' => ['column' => 'LowCardinality(Nullable(String))', 'type' => type_string()],
            'uuid' => ['column' => 'Nullable(UUID)', 'type' => type_uuid()],
            'day' => ['column' => 'Nullable(Date32)', 'type' => type_date()],
            'at' => ['column' => "Nullable(DateTime64(6, 'Europe/Warsaw'))", 'type' => type_datetime('Europe/Warsaw')],
            'time' => ['column' => 'Nullable(Time64(6))', 'type' => type_time()],
        ];
        $names = array_keys($types);
        $this->createTable('round_trip_nulls', implode(', ', array_map(
            static fn(string $name, array $type): string => "{$name} {$type['column']}",
            $names,
            $types,
        )));
        $rows = array_to_rows([array_fill_keys(
            $names,
            null,
        )], schema(...array_map(static fn(string $name, array $type) => Definitions::of($name, $type['type'], nullable: true), $names, $types)));

        df()->read(from_rows($rows))->write(to_clickhouse_table($this->client, 'round_trip_nulls'))->run();

        $extractor = from_clickhouse_stream($this->client, 'SELECT * FROM round_trip_nulls');

        $metadata = [
            'number' => ClickHouseMetadata::type('Nullable(UInt64)'),
            'price' => ClickHouseMetadata::precision(18)->merge(ClickHouseMetadata::scale(2)),
            'low' => ClickHouseMetadata::type('LowCardinality(Nullable(String))'),
        ];

        static::assertEquals(
            schema(...array_map(
                static fn(string $name, array $type) => Definitions::of(
                    $name,
                    $type['type'],
                    nullable: true,
                    metadata: $metadata[$name] ?? null,
                ),
                $names,
                $types,
            )),
            $extractor->schema(),
        );
        static::assertSame($rows->toArray(), df()->read($extractor)->fetch()->toArray());
    }
}
