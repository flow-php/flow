<?php

declare(strict_types=1);

namespace Flow\ClickHouse\Tests\Integration\Client;

use DateInterval;
use DateTimeImmutable;
use Flow\ClickHouse\Exception\TypeMappingException;
use Flow\ClickHouse\Tests\Context\TransportsContext;
use Flow\ClickHouse\Tests\Integration\ClickHouseTestCase;
use Flow\Types\Value\Uuid;
use PHPUnit\Framework\Attributes\DataProviderExternal;

use function array_diff_key;
use function array_keys;
use function array_map;
use function array_replace;
use function array_values;
use function Flow\ClickHouse\DSL\clickhouse_client;
use function Flow\ClickHouse\DSL\clickhouse_constructor_mapper;
use function Flow\ClickHouse\DSL\clickhouse_curl_transport;
use function Flow\ClickHouse\DSL\clickhouse_type_mapper;
use function implode;
use function iterator_to_array;
use function json_encode;

use const INF;
use const JSON_THROW_ON_ERROR;
use const NAN;

final class ClientTest extends ClickHouseTestCase
{
    private const array ACCEPTED_TYPES = [
        'int8' => 'Int8',
        'int16' => 'Int16',
        'int32' => 'Int32',
        'int64' => 'Int64',
        'int128' => 'Int128',
        'int256' => 'Int256',
        'uint8' => 'UInt8',
        'uint16' => 'UInt16',
        'uint32' => 'UInt32',
        'uint64' => 'UInt64',
        'uint128' => 'UInt128',
        'uint256' => 'UInt256',
        'decimal' => 'Decimal(18, 2)',
        'float32' => 'Float32',
        'float64' => 'Float64',
        'infinite' => 'Float64',
        'bool' => 'Bool',
        'string' => 'String',
        'fixed_string' => 'FixedString(3)',
        'enum8' => "Enum8('a' = 1, 'b, c)' = 2)",
        'enum16' => "Enum16('a' = 1000)",
        'ipv4' => 'IPv4',
        'ipv6' => 'IPv6',
        'uuid' => 'UUID',
        'date' => 'Date',
        'date32' => 'Date32',
        'date_time' => 'DateTime',
        'date_time_zone' => "DateTime('Asia/Tokyo')",
        'date_time64' => "DateTime64(6, 'Europe/Warsaw')",
        'time' => 'Time',
        'time64' => 'Time64(6)',
        'low_cardinality' => 'LowCardinality(Nullable(String))',
        'array' => 'Array(Nullable(UInt64))',
        'map' => 'Map(String, Decimal(18, 2))',
        'map_int' => 'Map(UInt8, Bool)',
        'tuple' => 'Tuple(a UInt8, `b c` Nullable(String))',
        'aggregate' => 'SimpleAggregateFunction(sum, UInt64)',
        'null_string' => 'Nullable(String)',
        'null_date_time' => 'Nullable(DateTime)',
        'null_decimal' => 'Nullable(Decimal(18, 2))',
        'empty_array' => 'Array(String)',
        'empty_map' => 'Map(String, String)',
    ];

    private const array REFUSED_BY_THE_EXTENSION = [
        'int256' => true,
        'uint256' => true,
        'infinite' => true,
        'map' => true,
        'map_int' => true,
    ];

    private const array STORED = [
        'int8' => -128,
        'int16' => -32_768,
        'int32' => -2_147_483_648,
        'int64' => -9_223_372_036_854_775_807,
        'int128' => '-170141183460469231731687303715884105728',
        'int256' => '-57896044618658097711785492504343953926634992332820282019728792003956564819968',
        'uint8' => 255,
        'uint16' => 65_535,
        'uint32' => 4_294_967_295,
        'uint64' => '18446744073709551615',
        'uint128' => '340282366920938463463374607431768211455',
        'uint256' => '115792089237316195423570985008687907853269984665640564039457584007913129639935',
        'decimal' => '1234.56',
        'float32' => 1.5,
        'float64' => 0.1,
        'infinite' => -INF,
        'bool' => true,
        'string' => "a\t\"ż\"\n",
        'fixed_string' => "ab\0",
        'enum8' => 'b, c)',
        'enum16' => 'a',
        'ipv4' => '127.0.0.1',
        'ipv6' => '2001:db8::1',
        'uuid' => '019d9293-793d-7036-918a-f19abffd545c',
        'date' => '2026-07-15',
        'date32' => '1900-01-01',
        'date_time' => '2026-07-15T10:34:56Z',
        'date_time_zone' => '2026-07-15T10:34:56Z',
        'date_time64' => '2026-07-15T10:34:56.123456Z',
        'time' => '10:20:30',
        'time64' => '10:20:30.123456',
        'low_cardinality' => 'low',
        'array' => ['1', null, '18446744073709551615'],
        'map' => ['a' => '1.5', '01' => '2.25'],
        'map_int' => [1 => true, 2 => false],
        'tuple' => ['a' => 1, 'b c' => null],
        'aggregate' => '7',
        'null_string' => null,
        'null_date_time' => null,
        'null_decimal' => null,
        'empty_array' => [],
        'empty_map' => [],
    ];

    #[DataProviderExternal(TransportsContext::class, 'transports')]
    public function test_a_row_with_every_accepted_type(string $transport): void
    {
        $refused = $transport === 'extension' ? self::REFUSED_BY_THE_EXTENSION : [];
        $types = array_diff_key(self::ACCEPTED_TYPES, $refused);
        $stored = array_diff_key(self::STORED, $refused);
        $this->createTable('client_types', implode(', ', array_map(
            static fn(string $name, string $type): string => "{$name} {$type}",
            array_keys($types),
            $types,
        )));
        $client = $this->client($transport);
        $client->insert('client_types', array_keys($stored), [
            array_values(array_replace($stored, array_diff_key(['infinite' => '-inf'], $refused))),
        ]);
        $time64 = new DateInterval('PT10H20M30S');
        $time64->f = 0.123456;

        static::assertSame($stored, $client->fetchSingle('SELECT * FROM client_types'));
        static::assertEquals(
            [
                ...$stored,
                'uuid' => new Uuid('019d9293-793d-7036-918a-f19abffd545c'),
                'date' => new DateTimeImmutable('2026-07-15 UTC'),
                'date32' => new DateTimeImmutable('1900-01-01 UTC'),
                'date_time' => new DateTimeImmutable('2026-07-15 10:34:56 UTC'),
                'date_time_zone' => new DateTimeImmutable('2026-07-15 19:34:56 Asia/Tokyo'),
                'date_time64' => new DateTimeImmutable('2026-07-15 12:34:56.123456 Europe/Warsaw'),
                'time' => new DateInterval('PT10H20M30S'),
                'time64' => $time64,
            ],
            $client->fetchSingleInto(clickhouse_type_mapper(), 'SELECT * FROM client_types'),
        );
    }

    #[DataProviderExternal(TransportsContext::class, 'transports')]
    public function test_a_map_with_text_keys_that_are_whole_numbers(string $transport): void
    {
        $this->createTable('client_map_keys', 'counts Map(String, Int64)');
        $client = $this->client($transport);
        $client->insert('client_map_keys', ['counts'], [[['1' => 5, '01' => 6, 'a' => 7]]]);

        static::assertSame(
            ['counts' => ['1' => 5, '01' => 6, 'a' => 7]],
            $client->fetch('SELECT * FROM client_map_keys'),
        );
        static::assertSame(
            ['counts' => ['k_1' => 5, 'k_01' => 6, 'k_a' => 7]],
            $client->fetchSingleInto(
                clickhouse_type_mapper(),
                "SELECT mapApply((k, v) -> (concat('k_', k), v), `counts`) AS counts FROM client_map_keys",
            ),
        );
        static::assertSame(
            ['counts' => '{"1":"5","01":"6","a":"7"}'],
            $client->fetchSingleInto(
                clickhouse_type_mapper(),
                'SELECT toJSONString(`counts`) AS counts FROM client_map_keys',
            ),
        );

        $this->expectException(TypeMappingException::class);
        $this->expectExceptionMessageIsOrContains('Column "counts" is a Map with text keys');

        $client->fetchSingleInto(clickhouse_type_mapper(), 'SELECT * FROM client_map_keys');
    }

    #[DataProviderExternal(TransportsContext::class, 'transports')]
    public function test_describe(string $transport): void
    {
        static::assertSame(
            [['name' => 'id', 'type' => 'UInt8']],
            $this->client($transport)->describe('SELECT {id:UInt8} AS id', ['id' => 1]),
        );
    }

    #[DataProviderExternal(TransportsContext::class, 'transports')]
    public function test_estimate(string $transport): void
    {
        $this->createTable('client_estimate', 'id UInt8');
        $client = $this->client($transport);
        $client->insert('client_estimate', ['id'], [[1], [2], [3]]);

        static::assertSame(
            [[
                'database' => $client->parameters()->database(),
                'table' => 'client_estimate',
                'parts' => 1,
                'rows' => 3,
                'marks' => 1,
            ]],
            $client->estimate('SELECT id FROM client_estimate WHERE id > {id:UInt8}', ['id' => 1]),
        );
        static::assertSame([], $client->estimate('SELECT number FROM numbers(10)'));
    }

    #[DataProviderExternal(TransportsContext::class, 'transports')]
    public function test_explain(string $transport): void
    {
        $this->tables[] = 'client_explain';
        $client = $this->client($transport);
        $client->execute('CREATE TABLE client_explain (id UInt8) ENGINE = MergeTree ORDER BY id');
        $client->insert('client_explain', ['id'], [[1], [2], [3]]);
        $plan = json_encode($client->explain('SELECT id FROM client_explain WHERE id = {id:UInt8}', [
            'id' => 2,
        ]), JSON_THROW_ON_ERROR);

        static::assertStringStartsWith('[{"Plan":{', $plan);
        static::assertStringContainsString('"Type":"PrimaryKey"', $plan);
    }

    #[DataProviderExternal(TransportsContext::class, 'transports')]
    public function test_fetch(string $transport): void
    {
        $client = $this->client($transport);
        $sql = 'SELECT number FROM numbers({count:UInt64})';

        static::assertSame(['number' => '0'], $client->fetch($sql, ['count' => 3]));
        static::assertSame(['number' => '0'], $client->fetchOne($sql, ['count' => 1]));
        static::assertSame(['number' => '0'], $client->fetchSingle($sql, ['count' => 1]));
        static::assertSame([['number' => '0'], ['number' => '1']], $client->fetchAll($sql, ['count' => 2]));
        static::assertSame(
            [['number' => '0'], ['number' => '1']],
            iterator_to_array($client->stream($sql, ['count' => 2])),
        );
    }

    #[DataProviderExternal(TransportsContext::class, 'transports')]
    public function test_fetch_into(string $transport): void
    {
        $client = $this->client($transport);
        $mapper = clickhouse_constructor_mapper(NamedUser::class);
        $sql = 'SELECT toUInt8(number) AS id, {name:String} AS name FROM numbers({count:UInt64})';
        $first = new NamedUser(0, 'a');

        static::assertEquals($first, $client->fetchInto($mapper, $sql, ['count' => 3, 'name' => 'a']));
        static::assertEquals($first, $client->fetchOneInto($mapper, $sql, ['count' => 1, 'name' => 'a']));
        static::assertEquals($first, $client->fetchSingleInto($mapper, $sql, ['count' => 1, 'name' => 'a']));
        static::assertEquals([$first, new NamedUser(1, 'a')], $client->fetchAllInto($mapper, $sql, [
            'count' => 2,
            'name' => 'a',
        ]));
        static::assertEquals([$first, new NamedUser(1, 'a')], iterator_to_array($client->streamInto($mapper, $sql, [
            'count' => 2,
            'name' => 'a',
        ])));
    }

    #[DataProviderExternal(TransportsContext::class, 'transports')]
    public function test_fetch_scalar(string $transport): void
    {
        $client = $this->client($transport);

        static::assertSame('a', $client->fetchScalar('SELECT {v:String}', ['v' => 'a']));
        static::assertSame('a', $client->fetchScalarString('SELECT {v:String}', ['v' => 'a']));
        static::assertSame(1.5, $client->fetchScalarFloat('SELECT {v:Float64}', ['v' => 1.5]));
        static::assertSame(3.5, $client->fetchScalarFloat('SELECT sum(toDecimal64(number, 2) + {v:Decimal(18, 2)}) FROM numbers(2)', [
            'v' => '1.25',
        ]));
        static::assertNan($client->fetchScalarFloat('SELECT {v:Float64}', ['v' => NAN]));
        static::assertSame(3, $client->fetchScalarInt('SELECT count() FROM numbers({v:UInt8})', ['v' => 3]));
        static::assertTrue($client->fetchScalarBool('SELECT 1 = {v:UInt8}', ['v' => 1]));
        static::assertFalse($client->fetchScalarBool('SELECT {v:Bool}', ['v' => false]));
        static::assertNull($client->fetchScalar('SELECT NULL'));
    }

    #[DataProviderExternal(TransportsContext::class, 'transports')]
    public function test_a_list_as_a_tuple_parameter_with_names(string $transport): void
    {
        static::assertSame("(1,'x')", $this->client(
            $transport,
        )->fetchScalar('SELECT toString({v:Tuple(a UInt8, b String)})', ['v' => [1, 'x']]));
    }

    #[DataProviderExternal(TransportsContext::class, 'transports')]
    public function test_is_connected(string $transport): void
    {
        static::assertTrue($this->client($transport)->isConnected());
        static::assertFalse(
            clickhouse_client(clickhouse_curl_transport(
                $this->transport->parameters()->withHost('127.0.0.1')->withPort(1),
            ))->isConnected(),
        );
    }

    public function test_null_and_nested_by_the_types_of_the_columns(): void
    {
        static::assertSame(
            ['nothing' => null, 'empty' => [], 'nested' => [['a' => 1, 'b' => 'x']]],
            $this->client('curl')->fetchSingleInto(
                clickhouse_type_mapper(),
                "SELECT NULL AS nothing, [] AS empty, CAST([(1, 'x')] AS Nested(a UInt8, b String)) AS nested",
            ),
        );
    }
}

final readonly class NamedUser
{
    public function __construct(
        public int $id,
        public string $name,
    ) {}
}
