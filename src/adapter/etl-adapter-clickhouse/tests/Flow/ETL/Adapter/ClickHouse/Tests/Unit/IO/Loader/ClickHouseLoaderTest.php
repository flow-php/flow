<?php

declare(strict_types=1);

namespace Flow\ETL\Adapter\ClickHouse\Tests\Unit\IO\Loader;

use DateInterval;
use DateTimeImmutable;
use Flow\ClickHouse\Client\QuerySummary;
use Flow\ClickHouse\Exception\QueryException;
use Flow\ClickHouse\Tests\Double\ScriptedTransport;
use Flow\ETL\Adapter\ClickHouse\IO\Loader\ClickHouseLoader;
use Flow\ETL\Adapter\ClickHouse\IO\Loader\Operation;
use Flow\ETL\Adapter\ClickHouse\Tests\Mother\ClientMother;
use Flow\ETL\Foundation\Describe\Rebuild;
use Flow\ETL\Foundation\Exception\InvalidArgumentException;
use Flow\ETL\Foundation\Exception\RuntimeException;
use Flow\ETL\Tests\Fixtures\Enum\BackedIntEnum;
use Flow\ETL\Tests\Fixtures\Enum\BasicEnum;
use Flow\ETL\Tests\FlowTestCase;
use Flow\ETL\Values\Schema\Definitions;
use Flow\Types\Type;
use Generator;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\Attributes\TestWith;
use PropertyHookType;
use Throwable;

use function Flow\ETL\Adapter\ClickHouse\clickhouse_delete_options;
use function Flow\ETL\Adapter\ClickHouse\clickhouse_update_options;
use function Flow\ETL\Adapter\ClickHouse\to_clickhouse_table;
use function Flow\ETL\DSL\array_to_rows;
use function Flow\ETL\DSL\flow_context;
use function Flow\ETL\DSL\int_schema;
use function Flow\ETL\DSL\rows;
use function Flow\ETL\DSL\schema;
use function Flow\ETL\DSL\string_schema;
use function Flow\Types\DSL\type_boolean;
use function Flow\Types\DSL\type_date;
use function Flow\Types\DSL\type_datetime;
use function Flow\Types\DSL\type_enum;
use function Flow\Types\DSL\type_float;
use function Flow\Types\DSL\type_html;
use function Flow\Types\DSL\type_html_element;
use function Flow\Types\DSL\type_integer;
use function Flow\Types\DSL\type_json;
use function Flow\Types\DSL\type_list;
use function Flow\Types\DSL\type_map;
use function Flow\Types\DSL\type_numeric_string;
use function Flow\Types\DSL\type_optional;
use function Flow\Types\DSL\type_string;
use function Flow\Types\DSL\type_structure;
use function Flow\Types\DSL\type_time;
use function Flow\Types\DSL\type_time_zone;
use function Flow\Types\DSL\type_uuid;
use function Flow\Types\DSL\type_xml;
use function Flow\Types\DSL\type_xml_element;
use function json_encode;
use function str_repeat;

use const INF;
use const JSON_PRESERVE_ZERO_FRACTION;
use const JSON_THROW_ON_ERROR;
use const JSON_UNESCAPED_SLASHES;
use const NAN;

final class ClickHouseLoaderTest extends FlowTestCase
{
    private const array DESCRIBE = [['name' => 'name', 'type' => 'String'], ['name' => 'type', 'type' => 'String']];

    /**
     * @return Generator<string, array{Type<mixed>, mixed, string}>
     */
    public static function values(): Generator
    {
        $winter = new DateTimeImmutable('2026-01-15 12:34:56.123456 UTC');
        $time = new DateInterval('PT10H20M30S');
        $fraction = new DateInterval('PT10H20M30S');
        $fraction->f = 0.000456;
        $negative = new DateInterval('PT1H');
        $negative->invert = 1;
        $document = '{"id":12345678901234567890, "p":1.10,"e":{},"l":[]}';

        yield 'integer' => [type_integer(), 5, '5'];
        yield 'float' => [type_float(), 0.1, '"0.1"'];
        yield 'whole float' => [type_float(), 1.0, '"1.0"'];
        yield 'NaN' => [type_float(), NAN, '"NAN"'];
        yield 'Inf' => [type_float(), INF, '"INF"'];
        yield 'negative Inf' => [type_float(), -INF, '"-INF"'];
        yield 'boolean' => [type_boolean(), true, 'true'];
        yield 'numeric string' => [type_numeric_string(), '18446744073709551615', '"18446744073709551615"'];
        yield 'string' => [type_string(), "it's\t\"a\"\n", '"it\'s\t\"a\"\n"'];
        yield 'enum' => [type_enum(PropertyHookType::class), PropertyHookType::Get, '"get"'];
        yield 'enum with an integer value' => [type_enum(BackedIntEnum::class), BackedIntEnum::two, '2'];
        yield 'enum without a value' => [type_enum(BasicEnum::class), BasicEnum::two, '"two"'];
        yield 'list of enums' => [
            type_list(type_optional(type_enum(PropertyHookType::class))),
            [PropertyHookType::Get, null, PropertyHookType::Set],
            '["get",null,"set"]',
        ];
        yield 'structure with an enum' => [
            type_structure(['hook' => type_enum(PropertyHookType::class)]),
            ['hook' => PropertyHookType::Set],
            '{"hook":"set"}',
        ];
        yield 'uuid' => [
            type_uuid(),
            '019d9293-793d-7036-918a-f19abffd545c',
            '"019d9293-793d-7036-918a-f19abffd545c"',
        ];
        yield 'time zone' => [type_time_zone(), 'Europe/Warsaw', '"Europe/Warsaw"'];
        yield 'date' => [type_date(), new DateTimeImmutable('1900-01-02 UTC'), '"1900-01-02"'];
        yield 'datetime' => [type_datetime(), $winter, '"2026-01-15T12:34:56.123456+00:00"'];
        yield 'datetime with a zone' => [
            type_datetime('Europe/Warsaw'),
            $winter,
            '"2026-01-15T12:34:56.123456+00:00"',
        ];
        yield 'first datetime' => [
            type_datetime(),
            new DateTimeImmutable('0001-01-01 UTC'),
            '"0001-01-01T00:00:00.000000+00:00"',
        ];
        yield 'last datetime' => [
            type_datetime(),
            new DateTimeImmutable('9999-12-31 23:59:59.999999 UTC'),
            '"9999-12-31T23:59:59.999999+00:00"',
        ];
        yield 'datetime with an old zone that has seconds in its offset' => [
            type_datetime('Asia/Tokyo'),
            new DateTimeImmutable('1850-06-01 12:00:00 UTC'),
            '"1850-06-01T12:00:00.000000+00:00"',
        ];
        yield 'first datetime, year 0 in its zone' => [
            type_datetime('America/New_York'),
            new DateTimeImmutable('0001-01-01 UTC'),
            '"0001-01-01T00:00:00.000000+00:00"',
        ];
        yield 'last datetime, year 10000 in its zone' => [
            type_datetime('Asia/Tokyo'),
            new DateTimeImmutable('9999-12-31 20:00:00 UTC'),
            '"9999-12-31T20:00:00.000000+00:00"',
        ];
        yield 'json' => [type_json(), $document, json_encode($document, JSON_THROW_ON_ERROR)];
        yield 'xml' => [type_xml(), '<a><b>1</b></a>', '"<a><b>1</b></a>"'];
        yield 'xml element' => [type_xml_element(), '<b>1</b>', '"<b>1</b>"'];
        yield 'html' => [
            type_html(),
            '<!DOCTYPE html><html><head></head><body><p>1</p></body></html>',
            '"<!DOCTYPE html><html><head></head><body><p>1</p></body></html>"',
        ];
        yield 'html element' => [type_html_element(), '<p>1</p>', '"<p>1</p>"'];
        yield 'time' => [type_time(), $time, '"10:20:30"'];
        yield 'time with microseconds' => [type_time(), $fraction, '"10:20:30.000456"'];
        yield 'midnight' => [type_time(), new DateInterval('PT0S'), '"00:00:00"'];
        yield 'negative time' => [type_time(), $negative, '"-01:00:00"'];
        yield 'time above a day' => [type_time(), new DateInterval('PT100H'), '"100:00:00"'];
        yield 'list' => [type_list(type_integer()), [1, 2], '[1,2]'];
        yield 'empty list' => [type_list(type_string()), [], '[]'];
        yield 'list with a null' => [type_list(type_optional(type_float())), [1.0, null], '[1.0,null]'];
        yield 'list of dates' => [
            type_list(type_date()),
            [new DateTimeImmutable('2026-01-15 UTC')],
            '["2026-01-15"]',
        ];
        yield 'list of times' => [type_list(type_optional(type_time())), [$time, null], '["10:20:30",null]'];
        yield 'list of lists of times' => [
            type_list(type_list(type_time())),
            [[$time], [], [$fraction]],
            '[["10:20:30"],[],["10:20:30.000456"]]',
        ];
        yield 'list of json' => [
            type_list(type_json()),
            [$document],
            json_encode([$document], JSON_THROW_ON_ERROR),
        ];
        yield 'map' => [type_map(type_string(), type_integer()), ['a' => 1], '{"a":1}'];
        yield 'map with integer keys' => [type_map(type_integer(), type_string()), ['a', 'b'], '{"0":"a","1":"b"}'];
        yield 'empty map' => [type_map(type_string(), type_integer()), [], '{}'];
        yield 'list of empty maps' => [type_list(type_map(type_string(), type_integer())), [[], []], '[{},{}]'];
        yield 'map of times' => [type_map(type_string(), type_time()), ['a' => $time], '{"a":"10:20:30"}'];
        yield 'map of lists of maps' => [
            type_map(type_string(), type_list(type_map(type_integer(), type_time()))),
            ['a' => [[$time], []]],
            '{"a":[{"0":"10:20:30"},{}]}',
        ];
        yield 'structure' => [
            type_structure([
                'at' => type_datetime('Europe/Warsaw'),
                'from' => type_time(),
                'to' => type_optional(type_time()),
                'raw' => type_json(),
                'id' => type_uuid(),
                'n' => type_integer(),
            ]),
            [
                'at' => $winter,
                'from' => $time,
                'to' => null,
                'raw' => '{"a": 1.0}',
                'id' => '019d9293-793d-7036-918a-f19abffd545c',
                'n' => 1,
            ],
            '{"at":"2026-01-15T12:34:56.123456+00:00","from":"10:20:30","to":null,"raw":"{\"a\": 1.0}","id":"019d9293-793d-7036-918a-f19abffd545c","n":1}',
        ];
    }

    /**
     * @return Generator<string, array{Type<mixed>, mixed, string}>
     */
    public static function refused_instants(): Generator
    {
        $year0 = new DateTimeImmutable('0000-06-01 UTC');

        yield 'year 0' => [type_datetime(), $year0, '0000-06-01 00:00:00 UTC'];
        yield 'last microsecond of year 0' => [
            type_datetime(),
            new DateTimeImmutable('0000-12-31 23:59:59.999999 UTC'),
            '0000-12-31 23:59:59 UTC',
        ];
        yield 'year below 0' => [type_datetime(), new DateTimeImmutable('-0044-03-15 UTC'), '-0044-03-15 00:00:00 UTC'];
        yield 'year 0 only in UTC' => [
            type_datetime('Asia/Tokyo'),
            new DateTimeImmutable('0000-12-31 23:00:00 UTC'),
            '0000-12-31 23:00:00 UTC',
        ];
        yield 'year 10000' => [
            type_datetime(),
            new DateTimeImmutable('9999-12-31 23:59:59 -05:00'),
            '10000-01-01 04:59:59 UTC',
        ];
        yield 'in a list' => [type_list(type_datetime()), [$year0], '0000-06-01 00:00:00 UTC'];
        yield 'in a map' => [type_map(type_string(), type_datetime()), ['a' => $year0], '0000-06-01 00:00:00 UTC'];
        yield 'in a structure' => [
            type_structure(['a' => type_list(type_optional(type_datetime()))]),
            ['a' => [null, $year0]],
            '0000-06-01 00:00:00 UTC',
        ];
    }

    public function test_a_not_finite_float_in_a_list_stays_a_float(): void
    {
        $transport = new ScriptedTransport()->willSummarize(new QuerySummary(null, 0, 0, 1, 0));

        to_clickhouse_table(ClientMother::on($transport), 'events')->load(array_to_rows([['v' => [
            INF,
        ]]], schema(Definitions::of('v', type_list(type_float())))), flow_context()->backend());

        static::assertSame([[[INF]]], $transport->inserts[0]['rows']);
    }

    /**
     * @param Type<mixed> $type
     */
    #[DataProvider('refused_instants')]
    public function test_an_instant_outside_the_years_of_the_server(Type $type, mixed $value, string $date): void
    {
        $transport = new ScriptedTransport();

        try {
            to_clickhouse_table(ClientMother::on($transport), 'events')->load(array_to_rows([
                ['at' => null],
                ['at' => $value],
            ], schema(Definitions::of('at', $type, nullable: true))), flow_context()->backend());
            static::fail('The instant was accepted.');
        } catch (InvalidArgumentException $e) {
            static::assertSame(
                "Column \"at\" for ClickHouse table \"events\" has the date {$date}, and ClickHouse reads only the years 1 to 9999.",
                $e->getMessage(),
            );
            static::assertSame([], $transport->calls);
        }
    }

    public function test_empty_rows_send_nothing(): void
    {
        $transport = new ScriptedTransport();

        to_clickhouse_table(ClientMother::on($transport), 'events')->load(
            rows(schema(int_schema('id'))),
            flow_context()->backend(),
        );

        static::assertSame([], $transport->calls);
    }

    /**
     * @return Generator<string, array{Operation, string}>
     */
    public static function updates(): Generator
    {
        $set = '`v\`` = arrayElement({column_1:Array(Nullable(String))}, indexOf({column_0:Array(UInt32)}, `id`)), `n` = arrayElement({column_2:Array(Int64)}, indexOf({column_0:Array(UInt32)}, `id`))';
        $where = '`id` IN {column_0:Array(UInt32)}';

        yield 'update' => [
            Operation::UPDATE,
            "ALTER TABLE `shop`.`orders` UPDATE {$set} WHERE {$where} SETTINGS mutations_sync = 2",
        ];
        yield 'lightweight update' => [
            Operation::LIGHTWEIGHT_UPDATE,
            "UPDATE `shop`.`orders` SET {$set} WHERE {$where}",
        ];
    }

    #[DataProvider('updates')]
    public function test_update_by_one_key(Operation $operation, string $sql): void
    {
        $transport = new ScriptedTransport()
            ->willStream(self::DESCRIBE, [
                ['name' => 'id', 'type' => 'UInt32'],
                ['name' => 'other', 'type' => 'UInt32'],
                ['name' => 'n', 'type' => 'Int64'],
                ['name' => 'v`', 'type' => 'Nullable(String)'],
            ])
            ->willSummarize(new QuerySummary(null, 0, 0, 0, 0));

        to_clickhouse_table(ClientMother::on($transport), 'shop.orders')
            ->withOperation($operation)
            ->withUpdateOptions(clickhouse_update_options(['id']))
            ->load(
                array_to_rows(
                    [['v`' => 'a', 'id' => 1, 'n' => 10], ['v`' => null, 'id' => 2, 'n' => 20]],
                    schema(string_schema('v`', nullable: true), int_schema('id'), int_schema('n')),
                ),
                flow_context()->backend(),
            );

        static::assertSame(
            [
                ['sql' => 'DESCRIBE TABLE `shop`.`orders`', 'parameters' => []],
                [
                    'sql' => $sql,
                    'parameters' => ['column_0' => [2, 1], 'column_1' => [null, 'a'], 'column_2' => [20, 10]],
                ],
            ],
            $transport->queries,
        );
    }

    public function test_update_by_two_keys(): void
    {
        $transport = new ScriptedTransport()
            ->willStream(self::DESCRIBE, [
                ['name' => 'id', 'type' => 'UInt32'],
                ['name' => 'country', 'type' => 'LowCardinality(String)'],
                ['name' => 'price', 'type' => 'Decimal(18, 2)'],
            ])
            ->willSummarize(new QuerySummary(null, 0, 0, 0, 0));

        to_clickhouse_table(ClientMother::on($transport), 'orders')
            ->withOperation(Operation::UPDATE)
            ->withUpdateOptions(clickhouse_update_options(['id', 'country']))
            ->load(
                array_to_rows(
                    [['price' => '1.5', 'country' => 'PL', 'id' => 1]],
                    schema(Definitions::of('price', type_numeric_string()), string_schema('country'), int_schema('id')),
                ),
                flow_context()->backend(),
            );

        $keys = 'arrayZip({column_0:Array(UInt32)}, {column_1:Array(LowCardinality(String))})';

        static::assertSame(
            [
                'sql' => "ALTER TABLE `orders` UPDATE `price` = arrayElement({column_2:Array(Decimal(18, 2))}, indexOf({$keys}, (`id`, `country`))) WHERE (`id`, `country`) IN {$keys} SETTINGS mutations_sync = 2",
                'parameters' => ['column_0' => [1], 'column_1' => ['PL'], 'column_2' => ['1.5']],
            ],
            $transport->queries[1],
        );
    }

    /**
     * @param non-empty-list<string> $keys
     * @param array<string, list<mixed>> $parameters
     */
    #[TestWith([['id'], '`id` IN {column_0:Array(UInt32)}', ['column_0' => [2, 1]]])]
    #[TestWith([
        ['name', 'id'],
        '(`name`, `id`) IN arrayZip({column_0:Array(String)}, {column_1:Array(UInt32)})',
        ['column_0' => ['b', 'a'], 'column_1' => [2, 1]],
    ])]
    public function test_delete(array $keys, string $where, array $parameters): void
    {
        $transport = new ScriptedTransport()
            ->willStream(self::DESCRIBE, [
                ['name' => 'id', 'type' => 'UInt32'],
                ['name' => 'name', 'type' => 'String'],
            ])
            ->willSummarize(new QuerySummary(null, 0, 0, 0, 0));

        to_clickhouse_table(ClientMother::on($transport), 'orders')
            ->withOperation(Operation::DELETE)
            ->withDeleteOptions(clickhouse_delete_options($keys))
            ->load(
                array_to_rows(
                    [['id' => 1, 'name' => 'a', 'not_in_table' => 1], ['id' => 2, 'name' => 'b', 'not_in_table' => 1]],
                    schema(int_schema('id'), string_schema('name'), int_schema('not_in_table')),
                ),
                flow_context()->backend(),
            );

        static::assertSame(
            ['sql' => "DELETE FROM `orders` WHERE {$where}", 'parameters' => $parameters],
            $transport->queries[1],
        );
    }

    /**
     * @return Generator<string, array{string, Type<mixed>, mixed, mixed}>
     */
    public static function updated_values(): Generator
    {
        $instant = new DateTimeImmutable('2026-01-15 12:34:56.123456 UTC');
        $time = new DateInterval('PT10H20M30S');

        yield 'time' => ['Time', type_time(), $time, '10:20:30'];
        yield 'float' => ['Float64', type_float(), 0.1, 0.1];
        yield 'infinite float' => ['Float64', type_float(), INF, INF];
        yield 'date' => ['Date', type_date(), new DateTimeImmutable('2026-01-15 UTC'), '2026-01-15'];
        yield 'enum' => ['String', type_enum(PropertyHookType::class), PropertyHookType::Get, 'get'];
        yield 'enum with an integer value' => ['Int8', type_enum(BackedIntEnum::class), BackedIntEnum::two, 2];
        yield 'enum without a value' => ['String', type_enum(BasicEnum::class), BasicEnum::two, 'two'];
        yield 'list of enums' => [
            'Array(String)',
            type_list(type_enum(PropertyHookType::class)),
            [PropertyHookType::Get, PropertyHookType::Set],
            ['get', 'set'],
        ];
        yield 'datetime with a zone' => ['DateTime64(6)', type_datetime('Europe/Warsaw'), $instant, $instant];
        yield 'list of datetimes' => [
            'Array(Nullable(DateTime64(6)))',
            type_list(type_optional(type_datetime())),
            [$instant, null],
            [$instant, null],
        ];
        yield 'map' => ['Map(String, Int64)', type_map(type_string(), type_integer()), ['a' => 1], ['a' => 1]];
        yield 'empty map' => ['Map(String, Int64)', type_map(type_string(), type_integer()), [], []];
        yield 'list of maps of datetimes' => [
            'Array(Map(UInt8, DateTime))',
            type_list(type_map(type_integer(), type_datetime())),
            [[1 => $instant], []],
            [[1 => $instant], []],
        ];
        yield 'structure' => [
            'Tuple(at DateTime64(6), n Nullable(Int64), t Time)',
            type_structure(['at' => type_datetime(), 'n' => type_optional(type_integer()), 't' => type_time()]),
            ['at' => $instant, 'n' => null, 't' => $time],
            ['at' => $instant, 'n' => null, 't' => '10:20:30'],
        ];
    }

    /**
     * @param Type<mixed> $type
     */
    #[DataProvider('updated_values')]
    public function test_updated_value(string $column, Type $type, mixed $value, mixed $parameter): void
    {
        $transport = new ScriptedTransport()
            ->willStream(self::DESCRIBE, [
                ['name' => 'id', 'type' => 'UInt32'],
                ['name' => 'v', 'type' => $column],
            ])
            ->willSummarize(new QuerySummary(null, 0, 0, 0, 0));

        to_clickhouse_table(ClientMother::on($transport), 'orders')
            ->withOperation(Operation::UPDATE)
            ->withUpdateOptions(clickhouse_update_options(['id']))
            ->load(
                array_to_rows([['id' => 1, 'v' => $value]], schema(int_schema('id'), Definitions::of('v', $type))),
                flow_context()->backend(),
            );

        static::assertEquals([$parameter], $transport->queries[1]['parameters']['column_1']);
    }

    public function test_batches_run_in_order_until_one_fails_and_the_types_are_read_once(): void
    {
        $text = str_repeat('a', 100_000);
        $error = QueryException::refused(400, 'Code: 241. DB::Exception: Memory limit exceeded', 'ALTER', null);
        $transport = new ScriptedTransport()
            ->willStream(self::DESCRIBE, [
                ['name' => 'id', 'type' => 'UInt32'],
                ['name' => 'v', 'type' => 'String'],
            ])
            ->willSummarize(new QuerySummary(null, 0, 0, 0, 0))
            ->willSummarize(new QuerySummary(null, 0, 0, 0, 0))
            ->willRefuse($error);
        $loader = to_clickhouse_table(ClientMother::on($transport), 'orders')
            ->withOperation(Operation::UPDATE)
            ->withUpdateOptions(clickhouse_update_options(['id']));
        $schema = schema(int_schema('id'), string_schema('v'));

        $loader->load(array_to_rows([['id' => 1, 'v' => $text]], $schema), flow_context()->backend());

        try {
            $loader->load(array_to_rows([
                ['id' => 2, 'v' => $text],
                ['id' => 3, 'v' => $text],
                ['id' => 4, 'v' => $text],
            ], $schema), flow_context()->backend());
            static::fail('The error of the server is lost.');
        } catch (RuntimeException $e) {
            static::assertSame(
                'Applied statements of this load on ClickHouse table "orders": 1 of 3. An update and a delete by key are safe to run again. '
                    . $error->getMessage(),
                $e->getMessage(),
            );
            static::assertSame(241, $e->getCode());
            static::assertSame($error, $e->getPrevious());
        }

        static::assertSame(['stream', 'execute', 'execute', 'execute'], $transport->calls);
        static::assertSame([1], $transport->queries[1]['parameters']['column_0']);
        static::assertSame([2], $transport->queries[2]['parameters']['column_0']);
        static::assertSame([3], $transport->queries[3]['parameters']['column_0']);
    }

    public function test_the_types_are_read_again_after_a_failed_read(): void
    {
        $error = QueryException::cannotConnect('http://clickhouse:8123', 7, 'DESCRIBE TABLE `orders`');
        $transport = new ScriptedTransport()
            ->willRefuse($error)
            ->willStream(self::DESCRIBE, [
                ['name' => 'id', 'type' => 'UInt32'],
                ['name' => 'v', 'type' => 'String'],
            ])
            ->willSummarize(new QuerySummary(null, 0, 0, 0, 0));
        $loader = to_clickhouse_table(ClientMother::on($transport), 'orders')
            ->withOperation(Operation::UPDATE)
            ->withUpdateOptions(clickhouse_update_options(['id']));
        $rows = array_to_rows([['id' => 1, 'v' => 'a']], schema(int_schema('id'), string_schema('v')));

        try {
            $loader->load($rows, flow_context()->backend());
            static::fail('The error of the server is lost.');
        } catch (QueryException $e) {
            static::assertSame($error, $e);
        }

        $loader->load($rows, flow_context()->backend());

        static::assertSame(['stream', 'stream', 'execute'], $transport->calls);
        static::assertSame(['a'], $transport->queries[2]['parameters']['column_1']);
    }

    public function test_a_row_that_cannot_be_sent_is_refused_before_the_first_statement(): void
    {
        $transport = new ScriptedTransport()->willStream(self::DESCRIBE, [
            ['name' => 'id', 'type' => 'UInt32'],
            ['name' => 'v', 'type' => 'String'],
        ]);

        try {
            to_clickhouse_table(ClientMother::on($transport), 'orders')
                ->withOperation(Operation::UPDATE)
                ->withUpdateOptions(clickhouse_update_options(['id']))
                ->load(
                    array_to_rows(
                        [
                            ['id' => 1, 'v' => str_repeat('a', 100_000)],
                            ['id' => 2, 'v' => str_repeat('a', 100_000)],
                            ['id' => 3, 'v' => str_repeat('a', 200_000)],
                        ],
                        schema(int_schema('id'), string_schema('v')),
                    ),
                    flow_context()->backend(),
                );
            static::fail('The row was accepted.');
        } catch (InvalidArgumentException $e) {
            static::assertStringStartsWith('A value of column "v" needs 200012 bytes in the URL.', $e->getMessage());
        }

        static::assertSame(['stream'], $transport->calls);
    }

    #[TestWith([Operation::UPDATE])]
    #[TestWith([Operation::LIGHTWEIGHT_UPDATE])]
    public function test_an_update_with_only_key_columns_is_refused(Operation $operation): void
    {
        $transport = new ScriptedTransport();

        try {
            to_clickhouse_table(ClientMother::on($transport), 'orders')
                ->withOperation($operation)
                ->withUpdateOptions(clickhouse_update_options(['id', 'country']))
                ->load(
                    array_to_rows([['id' => 1, 'country' => 'PL']], schema(int_schema('id'), string_schema('country'))),
                    flow_context()->backend(),
                );
            static::fail('The rows were accepted.');
        } catch (InvalidArgumentException $e) {
            static::assertSame(
                'The rows for ClickHouse table "orders" have only the key columns: id, country. An update needs a column that is not a key.',
                $e->getMessage(),
            );
        }

        static::assertSame([], $transport->calls);
    }

    /**
     * @return Generator<string, array{ClickHouseLoader, string}>
     */
    public static function options_of_another_operation(): Generator
    {
        $update = clickhouse_update_options(['id']);
        $delete = clickhouse_delete_options(['id']);

        yield 'update options, no operation' => [
            to_clickhouse_table(ClientMother::on(new ScriptedTransport()), 'orders')->withUpdateOptions($update),
            'UpdateOptions are set, but the operation INSERT does not read them. Call ->withOperation(Operation::UPDATE), or remove ->withUpdateOptions().',
        ];
        yield 'update options, delete' => [
            to_clickhouse_table(ClientMother::on(new ScriptedTransport()), 'orders')
                ->withOperation(Operation::DELETE)
                ->withDeleteOptions($delete)
                ->withUpdateOptions($update),
            'UpdateOptions are set, but the operation DELETE does not read them. Call ->withOperation(Operation::UPDATE), or remove ->withUpdateOptions().',
        ];
        yield 'delete options, no operation' => [
            to_clickhouse_table(ClientMother::on(new ScriptedTransport()), 'orders')->withDeleteOptions($delete),
            'DeleteOptions are set, but the operation INSERT does not read them. Call ->withOperation(Operation::DELETE), or remove ->withDeleteOptions().',
        ];
        yield 'delete options, update' => [
            to_clickhouse_table(ClientMother::on(new ScriptedTransport()), 'orders')
                ->withOperation(Operation::UPDATE)
                ->withUpdateOptions($update)
                ->withDeleteOptions($delete),
            'DeleteOptions are set, but the operation UPDATE does not read them. Call ->withOperation(Operation::DELETE), or remove ->withDeleteOptions().',
        ];
        yield 'delete options, lightweight update' => [
            to_clickhouse_table(ClientMother::on(new ScriptedTransport()), 'orders')
                ->withOperation(Operation::LIGHTWEIGHT_UPDATE)
                ->withDeleteOptions($delete),
            'DeleteOptions are set, but the operation LIGHTWEIGHT_UPDATE does not read them. Call ->withOperation(Operation::DELETE), or remove ->withDeleteOptions().',
        ];
    }

    #[DataProvider('options_of_another_operation')]
    public function test_options_that_the_operation_does_not_read(ClickHouseLoader $loader, string $message): void
    {
        $this->expectException(RuntimeException::class);
        $this->expectExceptionMessageIs($message);

        $loader->load(rows(schema(int_schema('id'))), flow_context()->backend());
    }

    public function test_a_not_finished_mutation_after_an_applied_statement_is_not_safe_to_run_again(): void
    {
        $text = str_repeat('a', 100_000);
        $error = QueryException::refused(500, 'Code: 341. DB::Exception: failed', 'ALTER', null);

        try {
            to_clickhouse_table(
                ClientMother::on(
                    new ScriptedTransport()
                        ->willStream(self::DESCRIBE, [['name' => 'id', 'type' => 'String']])
                        ->willSummarize(new QuerySummary(null, 0, 0, 0, 0))
                        ->willRefuse($error),
                ),
                'orders',
            )
                ->withOperation(Operation::DELETE)
                ->withDeleteOptions(clickhouse_delete_options(['id']))
                ->load(array_to_rows([
                    ['id' => $text . '1'],
                    ['id' => $text . '2'],
                ], schema(string_schema('id'))), flow_context()->backend());
            static::fail('The error of the server is lost.');
        } catch (RuntimeException $e) {
            static::assertStringStartsWith(
                'Applied statements of this load on ClickHouse table "orders": 1 of 2. A mutation on ClickHouse table "orders" did not finish (code 341)',
                $e->getMessage(),
            );
            static::assertStringNotContainsString('safe to run again', $e->getMessage());
            static::assertSame(341, $e->getCode());
            static::assertSame($error, $e->getPrevious());
        }
    }

    /**
     * @param list<string> $keys
     * @param class-string<Throwable> $class
     */
    #[TestWith([
        Operation::UPDATE,
        [],
        RuntimeException::class,
        "UpdateOptions must be set for UPDATE and LIGHTWEIGHT_UPDATE operations. Call ->withUpdateOptions(clickhouse_update_options(['id'])).",
    ])]
    #[TestWith([
        Operation::LIGHTWEIGHT_UPDATE,
        [],
        RuntimeException::class,
        "UpdateOptions must be set for UPDATE and LIGHTWEIGHT_UPDATE operations. Call ->withUpdateOptions(clickhouse_update_options(['id'])).",
    ])]
    #[TestWith([
        Operation::DELETE,
        [],
        RuntimeException::class,
        "DeleteOptions must be set for DELETE operation. Call ->withDeleteOptions(clickhouse_delete_options(['id'])).",
    ])]
    #[TestWith([
        Operation::UPDATE,
        ['id'],
        InvalidArgumentException::class,
        'Key column "id" is not in the rows. The rows have: name, price.',
    ])]
    #[TestWith([
        Operation::DELETE,
        ['name', 'id'],
        InvalidArgumentException::class,
        'Key column "id" is not in the rows. The rows have: name, price.',
    ])]
    #[TestWith([
        Operation::UPDATE,
        ['name'],
        InvalidArgumentException::class,
        'Column "price" is not in ClickHouse table "orders".',
    ])]
    public function test_errors_before_a_statement(
        Operation $operation,
        array $keys,
        string $class,
        string $message,
    ): void {
        $transport = new ScriptedTransport()->willStream(self::DESCRIBE, [['name' => 'name', 'type' => 'String']]);
        $loader = to_clickhouse_table(ClientMother::on($transport), 'orders')->withOperation($operation);

        if ($keys !== []) {
            match ($operation) {
                Operation::DELETE => $loader->withDeleteOptions(clickhouse_delete_options($keys)),
                default => $loader->withUpdateOptions(clickhouse_update_options($keys)),
            };
        }

        try {
            $loader->load(
                array_to_rows([['name' => 'a', 'price' => 1]], schema(string_schema('name'), int_schema('price'))),
                flow_context()->backend(),
            );
            static::fail('The rows were accepted.');
        } catch (InvalidArgumentException|RuntimeException $e) {
            static::assertInstanceOf($class, $e);
            static::assertSame($message, $e->getMessage());
        }

        static::assertNotContains('execute', $transport->calls);
    }

    #[TestWith([
        'shop.orders',
        420,
        'Cannot UPDATE key column `v`. (CANNOT_UPDATE_COLUMN)',
        'Cannot update column "v" of ClickHouse table "shop.orders": it is part of the sorting or partition key (code 420). Delete the rows by key and insert them again.',
    ])]
    #[TestWith([
        'orders',
        48,
        'Lightweight updates need enable_block_number_column and enable_block_offset_column',
        'A lightweight update needs a table with the settings enable_block_number_column = 1 and enable_block_offset_column = 1 (code 48). Create "orders" with them, or use Operation::UPDATE.',
    ])]
    #[TestWith([
        'shop.orders',
        341,
        'Mutation 0000000004 failed. Query: unknown',
        "A mutation on ClickHouse table \"shop.orders\" did not finish (code 341): Mutation 0000000004 failed. Query: unknown. Rows in other parts can already be changed, and every later statement on the table fails until the failed mutation is stopped. It is the oldest row of the table in system.mutations with is_done = 0. Stop it with KILL MUTATION WHERE database = 'shop' AND table = 'orders' AND mutation_id = '<id>'. The statements that waited behind it then finish on their own, so read system.mutations again before you run anything a second time.",
    ])]
    #[TestWith([
        "it's",
        341,
        'failed',
        "A mutation on ClickHouse table \"it's\" did not finish (code 341): failed. Rows in other parts can already be changed, and every later statement on the table fails until the failed mutation is stopped. It is the oldest row of the table in system.mutations with is_done = 0. Stop it with KILL MUTATION WHERE database = 'default' AND table = 'it\\'s' AND mutation_id = '<id>'. The statements that waited behind it then finish on their own, so read system.mutations again before you run anything a second time.",
    ])]
    public function test_the_text_of_a_server_code(string $table, int $code, string $server, string $message): void
    {
        $error = QueryException::refused(500, "Code: {$code}. DB::Exception: {$server}", 'ALTER TABLE x', null);

        try {
            to_clickhouse_table(
                ClientMother::on(
                    new ScriptedTransport()
                        ->willStream(self::DESCRIBE, [
                            ['name' => 'id', 'type' => 'UInt32'],
                            ['name' => 'v', 'type' => 'String'],
                        ])
                        ->willRefuse($error),
                ),
                $table,
            )
                ->withOperation(Operation::UPDATE)
                ->withUpdateOptions(clickhouse_update_options(['id']))
                ->load(
                    array_to_rows([['id' => 1, 'v' => 'a']], schema(int_schema('id'), string_schema('v'))),
                    flow_context()->backend(),
                );
            static::fail('The error of the server is lost.');
        } catch (RuntimeException $e) {
            static::assertSame($message, $e->getMessage());
            static::assertSame($code, $e->getCode());
            static::assertSame($error, $e->getPrevious());
        }
    }

    public function test_a_long_text_of_the_server_is_cut(): void
    {
        $this->expectException(RuntimeException::class);
        $this->expectExceptionMessageIsOrContains(
            'did not finish (code 341): ' . str_repeat('x', 2_000) . ' .... Rows in other parts',
        );

        to_clickhouse_table(
            ClientMother::on(
                new ScriptedTransport()
                    ->willStream(self::DESCRIBE, [['name' => 'id', 'type' => 'UInt32']])
                    ->willRefuse(QueryException::refused(
                        500,
                        'Code: 341. DB::Exception: ' . str_repeat('x', 2_001),
                        'DELETE',
                        null,
                    )),
            ),
            'orders',
        )
            ->withOperation(Operation::DELETE)
            ->withDeleteOptions(clickhouse_delete_options(['id']))
            ->load(array_to_rows([['id' => 1]], schema(int_schema('id'))), flow_context()->backend());
    }

    #[TestWith([48, "Table with engine Memory doesn't support lightweight updates"])]
    #[TestWith([420, 'Cannot update'])]
    #[TestWith([60, 'Unknown table'])]
    #[TestWith([241, 'Memory limit exceeded'])]
    public function test_another_error_of_the_server_keeps_its_text_and_code(int $code, string $server): void
    {
        $error = QueryException::refused(500, "Code: {$code}. DB::Exception: {$server}", 'DELETE', null);

        try {
            to_clickhouse_table(
                ClientMother::on(
                    new ScriptedTransport()
                        ->willStream(self::DESCRIBE, [['name' => 'id', 'type' => 'UInt32']])
                        ->willRefuse($error),
                ),
                'orders',
            )
                ->withOperation(Operation::DELETE)
                ->withDeleteOptions(clickhouse_delete_options(['id']))
                ->load(array_to_rows([['id' => 1]], schema(int_schema('id'))), flow_context()->backend());
            static::fail('The error of the server is lost.');
        } catch (RuntimeException $e) {
            static::assertSame($error->getMessage(), $e->getMessage());
            static::assertSame($code, $e->getCode());
            static::assertSame($error, $e->getPrevious());
        }
    }

    public function test_from_description(): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessageIs(ClickHouseLoader::class . ' holds live state and is never described');

        ClickHouseLoader::fromDescription([], new Rebuild());
    }

    public function test_one_load_is_one_insert_with_the_columns_of_the_schema(): void
    {
        $transport = new ScriptedTransport()->willSummarize(new QuerySummary(null, 0, 0, 2, 0));

        to_clickhouse_table(ClientMother::on($transport), 'other.events')->load(
            array_to_rows(
                [['id' => 1, 'name' => 'a'], ['name' => null, 'id' => 2]],
                schema(string_schema('name', nullable: true), int_schema('id')),
            ),
            flow_context()->backend(),
        );

        static::assertSame(
            [['table' => 'other.events', 'columns' => ['name', 'id'], 'rows' => [['a', 1], [null, 2]]]],
            $transport->inserts,
        );
    }

    public function test_the_table_is_the_collection_and_there_is_no_description(): void
    {
        $loader = to_clickhouse_table(ClientMother::any(), 'other.events');

        static::assertSame('other.events', $loader->collection());
        static::assertNull($loader->describe());
    }

    /**
     * @param Type<mixed> $type
     */
    #[DataProvider('values')]
    public function test_value(Type $type, mixed $value, string $sent): void
    {
        $transport = new ScriptedTransport()->willSummarize(new QuerySummary(null, 0, 0, 2, 0));

        to_clickhouse_table(ClientMother::on($transport), 'events')->load(array_to_rows([
            ['v' => $value],
            ['v' => null],
        ], schema(Definitions::of('v', $type, nullable: true))), flow_context()->backend());

        static::assertSame('[[' . $sent . '],[null]]', json_encode(
            $transport->inserts[0]['rows'],
            JSON_THROW_ON_ERROR | JSON_PRESERVE_ZERO_FRACTION | JSON_UNESCAPED_SLASHES,
        ));
    }
}
