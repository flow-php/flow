<?php

declare(strict_types=1);

namespace Flow\ClickHouse\Tests\Unit\Client;

use Closure;
use Flow\ClickHouse\Client\Client;
use Flow\ClickHouse\Client\QuerySummary;
use Flow\ClickHouse\Client\Telemetry\TraceableTransport;
use Flow\ClickHouse\Exception\NoResultException;
use Flow\ClickHouse\Exception\QueryException;
use Flow\ClickHouse\Exception\TooManyRowsException;
use Flow\ClickHouse\Schema\TypesMap;
use Flow\ClickHouse\Tests\Context\TelemetryContext;
use Flow\ClickHouse\Tests\Double\ScriptedTransport;
use Flow\ClickHouse\Tests\Double\SpyRowMapper;
use Flow\Types\Exception\InvalidTypeException;
use Generator;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\Attributes\TestWith;
use PHPUnit\Framework\TestCase;

use function array_slice;
use function count;
use function Flow\ClickHouse\DSL\clickhouse_catalog;
use function Flow\ClickHouse\DSL\clickhouse_client;
use function Flow\ClickHouse\DSL\clickhouse_connection_params;
use function Flow\ClickHouse\DSL\clickhouse_database;
use function Flow\ClickHouse\DSL\clickhouse_type_mapper;
use function Flow\ClickHouse\DSL\traceable_clickhouse_client;
use function Flow\Types\DSL\type_json;
use function iterator_to_array;
use function str_repeat;

use const NAN;

final class ClientTest extends TestCase
{
    private const array COLUMNS = [['name' => 'id', 'type' => 'UInt8'], ['name' => 'name', 'type' => 'String']];

    private const string SQL = 'SELECT id, name FROM users WHERE name != {name:String}';

    private const array PARAMETERS = ['name' => 'secret-value'];

    private const array ROWS = [
        ['id' => 1, 'name' => 'a'],
        ['id' => 2, 'name' => 'b'],
        ['id' => 3, 'name' => 'c'],
    ];

    /**
     * @return Generator<string, array{Closure(Client): mixed}>
     */
    public static function at_most_one_row(): Generator
    {
        yield 'fetchOne' => [static fn(Client $client): mixed => $client->fetchOne(self::SQL, self::PARAMETERS)];
        yield 'fetchOneInto' => [
            static fn(Client $client): mixed => $client->fetchOneInto(new SpyRowMapper(), self::SQL, self::PARAMETERS),
        ];
        yield 'fetchSingle' => [static fn(Client $client): mixed => $client->fetchSingle(self::SQL, self::PARAMETERS)];
        yield 'fetchSingleInto' => [
            static fn(Client $client): mixed => $client->fetchSingleInto(
                new SpyRowMapper(),
                self::SQL,
                self::PARAMETERS,
            ),
        ];
    }

    /**
     * @return Generator<string, array{Closure(Client): mixed, mixed}>
     */
    public static function fetch_methods(): Generator
    {
        $mapper = clickhouse_type_mapper();

        yield 'fetch' => [static fn(Client $client): mixed => $client->fetch(self::SQL), 'a'];
        yield 'fetchAll' => [static fn(Client $client): mixed => $client->fetchAll(self::SQL), 'a'];
        yield 'fetchAllInto' => [static fn(Client $client): mixed => $client->fetchAllInto($mapper, self::SQL), 'a'];
        yield 'fetchInto' => [static fn(Client $client): mixed => $client->fetchInto($mapper, self::SQL), 'a'];
        yield 'fetchOne' => [static fn(Client $client): mixed => $client->fetchOne(self::SQL), 'a'];
        yield 'fetchOneInto' => [static fn(Client $client): mixed => $client->fetchOneInto($mapper, self::SQL), 'a'];
        yield 'fetchScalar' => [static fn(Client $client): mixed => $client->fetchScalar(self::SQL), 'a'];
        yield 'fetchScalarBool' => [static fn(Client $client): mixed => $client->fetchScalarBool(self::SQL), true];
        yield 'fetchScalarFloat' => [static fn(Client $client): mixed => $client->fetchScalarFloat(self::SQL), 1.5];
        yield 'fetchScalarInt' => [static fn(Client $client): mixed => $client->fetchScalarInt(self::SQL), 1];
        yield 'fetchScalarString' => [static fn(Client $client): mixed => $client->fetchScalarString(self::SQL), 'a'];
        yield 'fetchSingle' => [static fn(Client $client): mixed => $client->fetchSingle(self::SQL), 'a'];
        yield 'fetchSingleInto' => [
            static fn(Client $client): mixed => $client->fetchSingleInto($mapper, self::SQL),
            'a',
        ];
        yield 'stream' => [static fn(Client $client): mixed => iterator_to_array($client->stream(self::SQL)), 'a'];
        yield 'streamInto' => [
            static fn(Client $client): mixed => iterator_to_array($client->streamInto($mapper, self::SQL)),
            'a',
        ];
        yield 'explain' => [static fn(Client $client): mixed => $client->explain(self::SQL), '[]'];
        yield 'isConnected' => [static fn(Client $client): mixed => $client->isConnected(), 'a'];
    }

    /**
     * @return Generator<string, array{Closure(Client): mixed}>
     */
    public static function exactly_one_row(): Generator
    {
        yield 'fetchSingle' => [static fn(Client $client): mixed => $client->fetchSingle(self::SQL, self::PARAMETERS)];
        yield 'fetchSingleInto' => [
            static fn(Client $client): mixed => $client->fetchSingleInto(
                new SpyRowMapper(),
                self::SQL,
                self::PARAMETERS,
            ),
        ];
    }

    /**
     * @return Generator<string, array{Closure(Client): mixed}>
     */
    public static function typed_scalars(): Generator
    {
        yield 'fetchScalarBool' => [
            static fn(Client $client): mixed => $client->fetchScalarBool(self::SQL, self::PARAMETERS),
        ];
        yield 'fetchScalarFloat' => [
            static fn(Client $client): mixed => $client->fetchScalarFloat(self::SQL, self::PARAMETERS),
        ];
        yield 'fetchScalarInt' => [
            static fn(Client $client): mixed => $client->fetchScalarInt(self::SQL, self::PARAMETERS),
        ];
        yield 'fetchScalarString' => [
            static fn(Client $client): mixed => $client->fetchScalarString(self::SQL, self::PARAMETERS),
        ];
    }

    /**
     * @return Generator<string, array{Closure(Client): mixed, string, mixed, mixed}>
     */
    public static function scalars(): Generator
    {
        yield 'Bool of Bool true' => [
            static fn(Client $client): mixed => $client->fetchScalarBool(self::SQL, self::PARAMETERS),
            'Bool',
            true,
            true,
        ];
        yield 'Bool of UInt8 1' => [
            static fn(Client $client): mixed => $client->fetchScalarBool(self::SQL, self::PARAMETERS),
            'UInt8',
            1,
            true,
        ];
        yield 'Bool of UInt8 0' => [
            static fn(Client $client): mixed => $client->fetchScalarBool(self::SQL, self::PARAMETERS),
            'UInt8',
            0,
            false,
        ];
        yield 'Float of Float64 1.5' => [
            static fn(Client $client): mixed => $client->fetchScalarFloat(self::SQL, self::PARAMETERS),
            'Float64',
            1.5,
            1.5,
        ];
        yield 'Float of UInt8 3' => [
            static fn(Client $client): mixed => $client->fetchScalarFloat(self::SQL, self::PARAMETERS),
            'UInt8',
            3,
            3.0,
        ];
        yield 'Float of Decimal(18, 2) 1234.56' => [
            static fn(Client $client): mixed => $client->fetchScalarFloat(self::SQL, self::PARAMETERS),
            'Decimal(18, 2)',
            '1234.56',
            1234.56,
        ];
        yield 'Float of Decimal(18, 2) -3' => [
            static fn(Client $client): mixed => $client->fetchScalarFloat(self::SQL, self::PARAMETERS),
            'Decimal(18, 2)',
            '-3',
            -3.0,
        ];
        yield 'Float of Int64 9007199254740993' => [
            static fn(Client $client): mixed => $client->fetchScalarFloat(self::SQL, self::PARAMETERS),
            'Int64',
            '9007199254740993',
            9_007_199_254_740_992.0,
        ];
        yield 'Int of Int64 -5' => [
            static fn(Client $client): mixed => $client->fetchScalarInt(self::SQL, self::PARAMETERS),
            'Int64',
            -5,
            -5,
        ];
        yield 'Int of UInt64 0' => [
            static fn(Client $client): mixed => $client->fetchScalarInt(self::SQL, self::PARAMETERS),
            'UInt64',
            '0',
            0,
        ];
        yield 'Int of UInt64 9223372036854775807' => [
            static fn(Client $client): mixed => $client->fetchScalarInt(self::SQL, self::PARAMETERS),
            'UInt64',
            '9223372036854775807',
            9_223_372_036_854_775_807,
        ];
        yield 'Int of Int128 -5' => [
            static fn(Client $client): mixed => $client->fetchScalarInt(self::SQL, self::PARAMETERS),
            'Int128',
            '-5',
            -5,
        ];
        yield 'String of String a' => [
            static fn(Client $client): mixed => $client->fetchScalarString(self::SQL, self::PARAMETERS),
            'String',
            'a',
            'a',
        ];
        yield 'String of UInt64 18446744073709551615' => [
            static fn(Client $client): mixed => $client->fetchScalarString(self::SQL, self::PARAMETERS),
            'UInt64',
            '18446744073709551615',
            '18446744073709551615',
        ];
    }

    /**
     * @return Generator<string, array{Closure(Client): mixed, mixed}>
     */
    public static function scalars_of_a_wrong_type(): Generator
    {
        yield 'Bool of 2' => [
            static fn(Client $client): mixed => $client->fetchScalarBool(self::SQL, self::PARAMETERS),
            2,
        ];
        yield 'Bool of -1' => [
            static fn(Client $client): mixed => $client->fetchScalarBool(self::SQL, self::PARAMETERS),
            -1,
        ];
        yield 'Bool of a text' => [
            static fn(Client $client): mixed => $client->fetchScalarBool(self::SQL, self::PARAMETERS),
            '1',
        ];
        yield 'Bool of null' => [
            static fn(Client $client): mixed => $client->fetchScalarBool(self::SQL, self::PARAMETERS),
            null,
        ];
        yield 'Float of a text' => [
            static fn(Client $client): mixed => $client->fetchScalarFloat(self::SQL, self::PARAMETERS),
            'a',
        ];
        yield 'Float of an empty text' => [
            static fn(Client $client): mixed => $client->fetchScalarFloat(self::SQL, self::PARAMETERS),
            '',
        ];
        yield 'Float of a text with an exponent' => [
            static fn(Client $client): mixed => $client->fetchScalarFloat(self::SQL, self::PARAMETERS),
            '1e2',
        ];
        yield 'Float of a text with a line break' => [
            static fn(Client $client): mixed => $client->fetchScalarFloat(self::SQL, self::PARAMETERS),
            "1.5\n",
        ];
        yield 'Float of null' => [
            static fn(Client $client): mixed => $client->fetchScalarFloat(self::SQL, self::PARAMETERS),
            null,
        ];
        yield 'Int of a' => [
            static fn(Client $client): mixed => $client->fetchScalarInt(self::SQL, self::PARAMETERS),
            'a',
        ];
        yield 'Int of 1.5' => [
            static fn(Client $client): mixed => $client->fetchScalarInt(self::SQL, self::PARAMETERS),
            '1.5',
        ];
        yield 'Int of 007' => [
            static fn(Client $client): mixed => $client->fetchScalarInt(self::SQL, self::PARAMETERS),
            '007',
        ];
        yield 'Int of 1.0' => [
            static fn(Client $client): mixed => $client->fetchScalarInt(self::SQL, self::PARAMETERS),
            1.0,
        ];
        yield 'Int of null' => [
            static fn(Client $client): mixed => $client->fetchScalarInt(self::SQL, self::PARAMETERS),
            null,
        ];
        yield 'String of 1' => [
            static fn(Client $client): mixed => $client->fetchScalarString(self::SQL, self::PARAMETERS),
            1,
        ];
        yield 'String of null' => [
            static fn(Client $client): mixed => $client->fetchScalarString(self::SQL, self::PARAMETERS),
            null,
        ];
    }

    public function test_accessors(): void
    {
        $parameters = clickhouse_connection_params(database: 'flow');
        $transport = new ScriptedTransport($parameters);
        $typesMap = new TypesMap(['JSON' => type_json()]);
        $client = clickhouse_client($transport, $typesMap);

        static::assertSame($parameters, $client->parameters());
        static::assertSame($transport, $client->transport());
        static::assertSame($typesMap, $client->typesMap());
        static::assertEquals(new TypesMap(), clickhouse_client($transport)->typesMap());
        static::assertSame([], $transport->calls);
    }

    public function test_clickhouse_client(): void
    {
        $transport = new ScriptedTransport();
        $typesMap = new TypesMap(['JSON' => type_json()]);
        $catalog = clickhouse_catalog([clickhouse_database('shop')]);

        static::assertEquals(new Client($transport), clickhouse_client($transport));
        static::assertEquals(
            new Client($transport, $typesMap, ['tenant' => 42], $catalog),
            clickhouse_client($transport, $typesMap, ['tenant' => 42], $catalog),
        );
        static::assertSame($transport, clickhouse_client($transport)->transport());
    }

    public function test_row_mappers_get_the_catalog_of_the_client(): void
    {
        $mapper = new SpyRowMapper();
        $catalog = clickhouse_catalog([clickhouse_database('shop')]);
        clickhouse_client(new ScriptedTransport()->willStream(self::COLUMNS, self::ROWS), catalog: $catalog)->fetchInto(
            $mapper,
            self::SQL,
        );

        static::assertSame($catalog, $mapper->contexts[0]->catalog());
    }

    public function test_describe(): void
    {
        $transport = new ScriptedTransport()->willDescribe(self::COLUMNS);

        static::assertSame(self::COLUMNS, clickhouse_client($transport)->describe(self::SQL, self::PARAMETERS));
        static::assertSame(['describe'], $transport->calls);
        static::assertSame([['sql' => self::SQL, 'parameters' => self::PARAMETERS]], $transport->queries);
    }

    public function test_estimate(): void
    {
        $transport = new ScriptedTransport()->willStream([
            ['name' => 'database', 'type' => 'String'],
            ['name' => 'table', 'type' => 'String'],
            ['name' => 'parts', 'type' => 'UInt64'],
            ['name' => 'rows', 'type' => 'UInt64'],
            ['name' => 'marks', 'type' => 'UInt64'],
        ], [
            ['database' => 'flow', 'table' => 'a', 'parts' => '1', 'rows' => '50000', 'marks' => '6'],
            ['database' => 'flow', 'table' => 'b', 'parts' => '2', 'rows' => '1000000', 'marks' => '123'],
        ]);

        static::assertSame(
            [
                ['database' => 'flow', 'table' => 'a', 'parts' => 1, 'rows' => 50_000, 'marks' => 6],
                ['database' => 'flow', 'table' => 'b', 'parts' => 2, 'rows' => 1_000_000, 'marks' => 123],
            ],
            clickhouse_client($transport)->estimate(self::SQL, self::PARAMETERS),
        );
        static::assertSame(
            [['sql' => 'EXPLAIN ESTIMATE ' . self::SQL, 'parameters' => self::PARAMETERS]],
            $transport->queries,
        );
    }

    public function test_estimate_without_a_line(): void
    {
        static::assertSame(
            [],
            clickhouse_client(new ScriptedTransport()->willStream([], []))->estimate('SELECT * FROM numbers(10)'),
        );
    }

    public function test_execute(): void
    {
        $summary = new QuerySummary('id-1', 1, 2, 3, 4);
        $transport = new ScriptedTransport()->willSummarize($summary);

        static::assertSame($summary, clickhouse_client($transport)->execute('DROP TABLE {t:Identifier}', [
            't' => 'users',
        ]));
        static::assertSame(['execute'], $transport->calls);
        static::assertSame(
            [['sql' => 'DROP TABLE {t:Identifier}', 'parameters' => ['t' => 'users']]],
            $transport->queries,
        );
    }

    #[TestWith(['INSERT INTO a VALUES (1); INSERT INTO a VALUES (2)'])]
    #[TestWith(['INSERT INTO a VALUES (1); DROP TABLE b'])]
    #[TestWith(['INSERT INTO a VALUES (1); no sql'])]
    #[TestWith(["-- load; it\nINSERT INTO a VALUES (1); DROP TABLE b"])]
    #[TestWith(['WITH 1 AS x INSERT INTO a SELECT x; DROP TABLE b'])]
    #[TestWith(['CREATE TABLE a (id UInt8); CREATE TABLE b (id UInt8)'])]
    #[TestWith(['INSERT INTO a FORMAT CSV a; b'])]
    public function test_execute_refuses_a_second_statement(string $sql): void
    {
        $transport = new ScriptedTransport();

        try {
            clickhouse_client($transport)->execute($sql);
            static::fail('The statement was sent.');
        } catch (QueryException $e) {
            static::assertSame(
                'The statement has text after ";". ClickHouse runs one statement per request, and after INSERT ... VALUES it drops the rest without an error. Send each statement on its own. Send rows with insert(). Query: '
                . $sql,
                $e->getMessage(),
            );
        }

        static::assertSame([], $transport->calls);
    }

    public function test_execute_sends_a_statement_with_a_semicolon_at_its_end(): void
    {
        $transport = new ScriptedTransport()->willSummarize(new QuerySummary(null, 0, 0, 0, 0));

        clickhouse_client($transport)->execute("INSERT INTO a VALUES ('b; c');");

        static::assertSame([['sql' => "INSERT INTO a VALUES ('b; c');", 'parameters' => []]], $transport->queries);
    }

    public function test_explain(): void
    {
        $transport = new ScriptedTransport()->willStream([['name' => 'explain', 'type' => 'String']], [[
            'explain' => "[\n  {\n    \"Plan\": {\"Indexes\": [{\"Parts\": 1}]}\n  }\n]",
        ]]);

        static::assertSame(
            [['Plan' => ['Indexes' => [['Parts' => 1]]]]],
            clickhouse_client($transport)->explain(self::SQL, self::PARAMETERS),
        );
        static::assertSame(
            [['sql' => 'EXPLAIN json = 1, indexes = 1 ' . self::SQL, 'parameters' => self::PARAMETERS]],
            $transport->queries,
        );
    }

    #[TestWith([0, null, 0, 0])]
    #[TestWith([1, self::ROWS[0], 1, 1])]
    #[TestWith([3, self::ROWS[0], 1, 1])]
    public function test_fetch(int $rows, ?array $expected, int $readRows, int $destroyedStreams): void
    {
        $transport = new ScriptedTransport()->willStream(self::COLUMNS, array_slice(self::ROWS, 0, $rows));

        static::assertSame($expected, clickhouse_client($transport)->fetch(self::SQL, self::PARAMETERS));
        static::assertSame($readRows, $transport->readRows);
        static::assertSame($destroyedStreams, $transport->destroyedStreams);
        static::assertSame([['sql' => self::SQL, 'parameters' => self::PARAMETERS]], $transport->queries);
    }

    #[TestWith([0])]
    #[TestWith([1])]
    #[TestWith([3])]
    public function test_fetch_all(int $rows): void
    {
        $expected = array_slice(self::ROWS, 0, $rows);
        $transport = new ScriptedTransport()->willStream(self::COLUMNS, $expected);

        static::assertSame($expected, clickhouse_client($transport)->fetchAll(self::SQL, self::PARAMETERS));
        static::assertSame(0, $transport->destroyedStreams);
    }

    #[TestWith([0])]
    #[TestWith([1])]
    #[TestWith([3])]
    public function test_fetch_all_into(int $rows): void
    {
        $expected = array_slice(self::ROWS, 0, $rows);
        $mapper = new SpyRowMapper();
        static::assertCount($rows, clickhouse_client(new ScriptedTransport()->willStream(self::COLUMNS, $expected))
            ->fetchAllInto($mapper, self::SQL, self::PARAMETERS));
        static::assertSame($expected, $mapper->rows);
    }

    #[TestWith([0, null, 0])]
    #[TestWith([1, 'mapped', 1])]
    #[TestWith([3, 'mapped', 1])]
    public function test_fetch_into(int $rows, ?string $expected, int $readRows): void
    {
        $mapper = new SpyRowMapper();
        $transport = new ScriptedTransport()->willStream(self::COLUMNS, array_slice(self::ROWS, 0, $rows));

        static::assertSame($expected, clickhouse_client($transport)->fetchInto($mapper, self::SQL, self::PARAMETERS));
        static::assertSame($readRows, $transport->readRows);
        static::assertSame($readRows, $transport->destroyedStreams);
        static::assertCount($readRows, $mapper->rows);
    }

    #[TestWith([0, null])]
    #[TestWith([1, self::ROWS[0]])]
    public function test_fetch_one(int $rows, ?array $expected): void
    {
        $transport = new ScriptedTransport()->willStream(self::COLUMNS, array_slice(self::ROWS, 0, $rows));

        static::assertSame($expected, clickhouse_client($transport)->fetchOne(self::SQL, self::PARAMETERS));
        static::assertSame($rows, $transport->readRows);
        static::assertSame(0, $transport->destroyedStreams);
    }

    #[TestWith([0, null])]
    #[TestWith([1, 'mapped'])]
    public function test_fetch_one_into(int $rows, ?string $expected): void
    {
        $mapper = new SpyRowMapper();
        static::assertSame($expected, clickhouse_client(new ScriptedTransport()->willStream(self::COLUMNS, array_slice(
            self::ROWS,
            0,
            $rows,
        )))
            ->fetchOneInto($mapper, self::SQL, self::PARAMETERS));
        static::assertCount($rows, $mapper->rows);
    }

    /**
     * @param Closure(Client): mixed $call
     */
    #[DataProvider('at_most_one_row')]
    public function test_more_than_one_row(Closure $call): void
    {
        $transport = new ScriptedTransport()->willStream(self::COLUMNS, self::ROWS);

        try {
            $call(clickhouse_client($transport));
        } catch (TooManyRowsException $e) {
            static::assertSame(
                'The query returned more than one row, at most one is expected. Query: ' . self::SQL,
                $e->getMessage(),
            );
            static::assertSame(2, $transport->readRows);
            static::assertSame(1, $transport->destroyedStreams);

            return;
        }

        static::fail('The second row was not noticed.');
    }

    /**
     * @param Closure(Client): mixed $call
     */
    #[DataProvider('exactly_one_row')]
    public function test_no_row(Closure $call): void
    {
        $this->expectExceptionObject(new NoResultException(self::SQL));

        $call(clickhouse_client(new ScriptedTransport()->willStream(self::COLUMNS, [])));
    }

    public function test_exception_messages(): void
    {
        static::assertSame(
            'The query returned no rows, exactly one is expected. Query: SELECT 1',
            new NoResultException('SELECT 1')->getMessage(),
        );
        static::assertSame(
            'The query returned no rows, exactly one is expected. Query: ' . str_repeat('a', 1_000),
            new NoResultException(str_repeat('a', 1_000))->getMessage(),
        );
        static::assertSame(
            'The query returned no rows, exactly one is expected. Query: ' . str_repeat('a', 999) . ' ...',
            new NoResultException(str_repeat('a', 999) . 'ż')->getMessage(),
        );
        static::assertSame(
            'The query returned more than one row, at most one is expected. Query: ' . str_repeat('a', 999) . ' ...',
            new TooManyRowsException(str_repeat('a', 999) . 'ż')->getMessage(),
        );
    }

    #[TestWith([0, null])]
    #[TestWith([1, 1])]
    #[TestWith([3, 1])]
    public function test_fetch_scalar(int $rows, ?int $expected): void
    {
        $transport = new ScriptedTransport()->willStream(self::COLUMNS, array_slice(self::ROWS, 0, $rows));

        static::assertSame($expected, clickhouse_client($transport)->fetchScalar(self::SQL, self::PARAMETERS));
        static::assertSame($rows === 0 ? 0 : 1, $transport->readRows);
    }

    /**
     * @param Closure(Client): mixed $call
     */
    #[DataProvider('scalars')]
    public function test_fetch_scalar_of_a_type(Closure $call, string $type, mixed $value, mixed $expected): void
    {
        $transport = new ScriptedTransport()->willStream([['name' => 'v', 'type' => $type]], [['v' => $value]]);

        static::assertSame($expected, $call(clickhouse_client($transport)));
        static::assertSame([['sql' => self::SQL, 'parameters' => self::PARAMETERS]], $transport->queries);
    }

    /**
     * @param Closure(Client): mixed $call
     */
    #[DataProvider('scalars_of_a_wrong_type')]
    public function test_fetch_scalar_of_a_wrong_type(Closure $call, mixed $value): void
    {
        $this->expectException(InvalidTypeException::class);
        $this->expectExceptionMessageIsOrContains('Expected type "');

        $call(clickhouse_client(new ScriptedTransport()->willStream([['name' => 'v', 'type' => 'String']], [[
            'v' => $value,
        ]])));
    }

    /**
     * @param Closure(Client): mixed $call
     */
    #[DataProvider('typed_scalars')]
    public function test_fetch_scalar_of_a_type_without_a_row(Closure $call): void
    {
        $this->expectException(InvalidTypeException::class);

        $call(clickhouse_client(new ScriptedTransport()->willStream(self::COLUMNS, [])));
    }

    #[TestWith(['UInt64', '9223372036854775808'])]
    #[TestWith(['Int128', '-9223372036854775809'])]
    public function test_fetch_scalar_int_outside_the_php_integer(string $type, string $value): void
    {
        $this->expectExceptionObject(
            new InvalidTypeException(
                "The value {$value} does not fit into an int of PHP. Use fetchScalarString() for UInt64, Int128, Int256 and larger types.",
            ),
        );

        clickhouse_client(new ScriptedTransport()->willStream([['name' => 'v', 'type' => $type]], [[
            'v' => $value,
        ]]))
            ->fetchScalarInt('SELECT 1');
    }

    public function test_fetch_scalar_keeps_nan(): void
    {
        static::assertNan(
            clickhouse_client(new ScriptedTransport()->willStream([['name' => 'v', 'type' => 'Float64']], [[
                'v' => NAN,
            ]]))
                ->fetchScalarFloat('SELECT nan'),
        );
    }

    public function test_fetch_single(): void
    {
        static::assertSame(self::ROWS[0], clickhouse_client(new ScriptedTransport()->willStream(self::COLUMNS, [
            self::ROWS[0],
        ]))
            ->fetchSingle(self::SQL, self::PARAMETERS));
    }

    public function test_fetch_single_into(): void
    {
        $mapper = new SpyRowMapper();
        static::assertSame('mapped', clickhouse_client(new ScriptedTransport()->willStream(self::COLUMNS, [
            self::ROWS[0],
        ]))
            ->fetchSingleInto($mapper, self::SQL, self::PARAMETERS));
        static::assertSame([self::ROWS[0]], $mapper->rows);
    }

    public function test_insert(): void
    {
        $summary = new QuerySummary('id-1', 0, 0, 2, 4);
        $transport = new ScriptedTransport()->willSummarize($summary);

        static::assertSame($summary, clickhouse_client($transport)->insert('users', ['id'], [[1], [2]]));
        static::assertSame(['insert'], $transport->calls);
        static::assertSame([['table' => 'users', 'columns' => ['id'], 'rows' => [[1], [2]]]], $transport->inserts);
    }

    public function test_is_connected(): void
    {
        static::assertTrue(
            clickhouse_client(new ScriptedTransport()->willStream([['name' => 'one', 'type' => 'UInt8']], [[
                'one' => 1,
            ]]))->isConnected(),
        );
    }

    public function test_is_connected_throws_an_error_of_the_server(): void
    {
        $error = QueryException::refused(401, 'Code: 194. DB::Exception: Authentication failed.', 'SELECT 1', null);

        $this->expectExceptionObject($error);

        clickhouse_client(new ScriptedTransport()->willRefuse($error))->isConnected();
    }

    public function test_is_connected_without_a_connection(): void
    {
        static::assertFalse(
            clickhouse_client(new ScriptedTransport()->willRefuse(QueryException::cannotConnect(
                'http://localhost:8123',
                7,
                'SELECT 1',
            )))->isConnected(),
        );
    }

    public function test_one_context_for_each_query(): void
    {
        $mapper = new SpyRowMapper();
        $client = clickhouse_client(
            new ScriptedTransport()
                ->willStream(self::COLUMNS, self::ROWS)
                ->willStream(self::COLUMNS, self::ROWS),
            new TypesMap(),
            ['tenant' => 42],
        );

        $client->fetchAllInto($mapper, self::SQL, self::PARAMETERS);
        iterator_to_array($client->streamInto($mapper, 'SELECT 2'));

        static::assertCount(6, $mapper->contexts);
        static::assertSame($mapper->contexts[0], $mapper->contexts[2]);
        static::assertSame($mapper->contexts[3], $mapper->contexts[5]);
        static::assertNotSame($mapper->contexts[0], $mapper->contexts[3]);
        static::assertSame($client, $mapper->contexts[0]->client());
        static::assertSame(self::SQL, $mapper->contexts[0]->query());
        static::assertSame(self::PARAMETERS, $mapper->contexts[0]->parameters());
        static::assertSame(self::COLUMNS, $mapper->contexts[0]->columns());
        static::assertSame(['tenant' => 42], $mapper->contexts[0]->all());
        static::assertSame('SELECT 2', $mapper->contexts[3]->query());
    }

    #[TestWith([0])]
    #[TestWith([1])]
    #[TestWith([3])]
    public function test_stream(int $rows): void
    {
        $transport = new ScriptedTransport()->willStream(self::COLUMNS, array_slice(self::ROWS, 0, $rows));
        $stream = clickhouse_client($transport)->stream(self::SQL, self::PARAMETERS);
        $read = [];

        static::assertSame([['sql' => self::SQL, 'parameters' => self::PARAMETERS]], $transport->queries);

        foreach ($stream as $row) {
            $read[] = $row;
            static::assertSame(count($read), $transport->readRows);
        }

        static::assertSame(array_slice(self::ROWS, 0, $rows), $read);
    }

    #[TestWith([0])]
    #[TestWith([1])]
    #[TestWith([3])]
    public function test_stream_into(int $rows): void
    {
        $transport = new ScriptedTransport()->willStream(self::COLUMNS, array_slice(self::ROWS, 0, $rows));
        $stream = clickhouse_client($transport)->streamInto(new SpyRowMapper(), self::SQL, self::PARAMETERS);
        $read = 0;

        static::assertSame([['sql' => self::SQL, 'parameters' => self::PARAMETERS]], $transport->queries);

        foreach ($stream as $mapped) {
            static::assertSame('mapped', $mapped);
            static::assertSame(++$read, $transport->readRows);
        }

        static::assertSame($rows, $read);
    }

    public function test_stream_into_a_type_from_the_columns(): void
    {
        $transport = new ScriptedTransport()->willStream(self::COLUMNS, self::ROWS);

        static::assertSame(
            self::ROWS,
            iterator_to_array(clickhouse_client($transport)->streamInto(clickhouse_type_mapper(), self::SQL)),
        );
        static::assertSame(['stream'], $transport->calls);
    }

    public function test_stream_into_that_is_left(): void
    {
        $transport = new ScriptedTransport()->willStream(self::COLUMNS, self::ROWS);

        foreach (clickhouse_client($transport)->streamInto(new SpyRowMapper(), self::SQL) as $_) {
            break;
        }

        static::assertSame(1, $transport->readRows);
        static::assertSame(1, $transport->destroyedStreams);
    }

    /**
     * @param Closure(Client): mixed $fetch
     */
    #[DataProvider('fetch_methods')]
    public function test_telemetry_has_one_span_for_a_fetch(Closure $fetch, mixed $value): void
    {
        $telemetry = new TelemetryContext();
        $transport = new ScriptedTransport()->willStream([['name' => 'v', 'type' => 'String']], [['v' => $value]]);
        $fetch(clickhouse_client($transport)->withTelemetry($telemetry->config()));

        static::assertSame(['stream'], $transport->calls);
        static::assertCount(1, $telemetry->startedSpans());
        static::assertCount(1, $telemetry->spans());
        static::assertSame(1, $telemetry->spans()[0]->attributes()['db.response.returned_rows']);
    }

    #[TestWith([true])]
    #[TestWith([false])]
    public function test_telemetry_keeps_the_type_map_the_context_and_the_catalog(bool $dsl): void
    {
        $telemetry = new TelemetryContext();
        $mapper = new SpyRowMapper();
        $typesMap = new TypesMap(['JSON' => type_json()]);
        $catalog = clickhouse_catalog([clickhouse_database('shop')]);
        $transport = new ScriptedTransport()->willStream(self::COLUMNS, self::ROWS);
        $client = clickhouse_client($transport, $typesMap, ['tenant' => 42], $catalog);
        $traceable = $dsl
            ? traceable_clickhouse_client($client, $telemetry->config())
            : $client->withTelemetry($telemetry->config());
        $traceable->fetchInto($mapper, self::SQL);

        static::assertNotSame($client, $traceable);
        static::assertSame($transport, $client->transport());
        static::assertInstanceOf(TraceableTransport::class, $traceable->transport());
        static::assertSame($typesMap, $traceable->typesMap());
        static::assertSame(['tenant' => 42], $mapper->contexts[0]->all());
        static::assertSame($catalog, $mapper->contexts[0]->catalog());
        static::assertCount(1, $telemetry->spans());
    }

    public function test_telemetry_on_another_decorator(): void
    {
        $inner = new TelemetryContext();
        $outer = new TelemetryContext();
        $client = clickhouse_client(new ScriptedTransport()->willStream(self::COLUMNS, self::ROWS));

        static::assertSame(
            self::ROWS,
            $client
                ->withTransport(new TraceableTransport($client->transport(), $inner->config()))
                ->withTelemetry($outer->config())
                ->fetchAll(self::SQL),
        );
        static::assertCount(1, $inner->spans());
        static::assertCount(1, $outer->spans());
    }

    public function test_telemetry_under_another_decorator(): void
    {
        $inner = new TelemetryContext();
        $outer = new TelemetryContext();
        $client = clickhouse_client(new ScriptedTransport()->willStream(self::COLUMNS, self::ROWS))
            ->withTelemetry($inner->config());

        static::assertSame(
            self::ROWS,
            $client->withTransport(new TraceableTransport($client->transport(), $outer->config()))->fetchAll(self::SQL),
        );
        static::assertCount(1, $inner->spans());
        static::assertCount(1, $outer->spans());
    }

    public function test_with_transport(): void
    {
        $mapper = new SpyRowMapper();
        $typesMap = new TypesMap(['JSON' => type_json()]);
        $transport = new ScriptedTransport()->willStream(self::COLUMNS, self::ROWS);
        $client = clickhouse_client(new ScriptedTransport(), $typesMap, ['tenant' => 42]);
        $other = $client->withTransport($transport);
        $other->fetchInto($mapper, self::SQL);

        static::assertNotSame($client, $other);
        static::assertNotSame($transport, $client->transport());
        static::assertSame($transport, $other->transport());
        static::assertSame($typesMap, $other->typesMap());
        static::assertSame(['tenant' => 42], $mapper->contexts[0]->all());
    }
}
