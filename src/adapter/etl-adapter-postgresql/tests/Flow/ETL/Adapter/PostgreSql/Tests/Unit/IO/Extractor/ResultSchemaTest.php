<?php

declare(strict_types=1);

namespace Flow\ETL\Adapter\PostgreSql\Tests\Unit\IO\Extractor;

use Flow\ETL\Adapter\PostgreSql\IO\Extractor\ReadQuery;
use Flow\ETL\Adapter\PostgreSql\IO\Extractor\ResultSchema;
use Flow\ETL\Adapter\PostgreSql\Tests\Double\SpyClient;
use Flow\ETL\Adapter\PostgreSql\Tests\Fixtures\Converter\MoneyAsFloatConverter;
use Flow\ETL\Adapter\PostgreSql\Tests\Fixtures\Converter\Mood;
use Flow\ETL\Adapter\PostgreSql\Tests\Fixtures\Converter\MoodConverter;
use Flow\ETL\Adapter\PostgreSql\Tests\Fixtures\Converter\PointConverter;
use Flow\ETL\Adapter\PostgreSql\Tests\Mother\ColumnMother;
use Flow\ETL\Foundation\Exception\SchemaNotDerivableException;
use Flow\ETL\Tests\FlowTestCase;
use Flow\PostgreSql\Client\Exception\PostgreSqlError;
use Flow\PostgreSql\Client\Exception\QueryException;
use Flow\PostgreSql\Client\Types\Converter\HstoreConverter;
use Flow\PostgreSql\Client\Types\ValueConverters;
use Flow\Types\Type;
use Generator;
use PHPUnit\Framework\Attributes\DataProvider;
use RuntimeException;

use function extension_loaded;
use function Flow\ETL\DSL\definition_from_type;
use function Flow\ETL\DSL\schema;
use function Flow\Types\DSL\type_boolean;
use function Flow\Types\DSL\type_date;
use function Flow\Types\DSL\type_datetime;
use function Flow\Types\DSL\type_enum;
use function Flow\Types\DSL\type_float;
use function Flow\Types\DSL\type_integer;
use function Flow\Types\DSL\type_json;
use function Flow\Types\DSL\type_list;
use function Flow\Types\DSL\type_map;
use function Flow\Types\DSL\type_numeric_string;
use function Flow\Types\DSL\type_optional;
use function Flow\Types\DSL\type_string;
use function Flow\Types\DSL\type_time;
use function Flow\Types\DSL\type_uuid;
use function Flow\Types\DSL\type_xml;

final class ResultSchemaTest extends FlowTestCase
{
    /**
     * @return Generator<string, array{string, Type<mixed>}>
     */
    public static function provide_postgresql_types_with_their_flow_type(): Generator
    {
        yield 'int2' => ['int2', type_integer()];
        yield 'int4' => ['int4', type_integer()];
        yield 'int8' => ['int8', type_integer()];
        yield 'oid' => ['oid', type_integer()];
        yield 'float4' => ['float4', type_float()];
        yield 'float8' => ['float8', type_float()];
        yield 'numeric' => ['numeric', type_numeric_string()];
        yield 'bool' => ['bool', type_boolean()];
        yield 'text' => ['text', type_string()];
        yield 'varchar' => ['varchar', type_string()];
        yield 'bpchar' => ['bpchar', type_string()];
        yield 'bytea' => ['bytea', type_string()];
        yield 'date' => ['date', type_date()];
        yield 'time' => ['time', type_time()];
        yield 'timetz' => ['timetz', type_time()];
        yield 'timestamp' => ['timestamp', type_datetime()];
        yield 'timestamptz' => ['timestamptz', type_datetime()];
        yield 'uuid' => ['uuid', type_uuid()];
        yield 'json' => ['json', type_json()];
        yield 'jsonb' => ['jsonb', type_json()];
        yield 'xml' => ['xml', type_xml()];
        yield 'inet' => ['inet', type_string()];
        yield 'cidr' => ['cidr', type_string()];
        yield 'macaddr' => ['macaddr', type_string()];
        yield 'money' => ['money', type_string()];
        yield 'int4range' => ['int4range', type_string()];
        yield 'int8range' => ['int8range', type_string()];
        yield 'numrange' => ['numrange', type_string()];
        yield 'tsrange' => ['tsrange', type_string()];
        yield 'tstzrange' => ['tstzrange', type_string()];
        yield 'daterange' => ['daterange', type_string()];

        foreach ([
            'interval',
            'char',
            'citext',
            'record',
            'point',
            'line',
            'lseg',
            'box',
            'path',
            'polygon',
            'circle',
            'macaddr8',
            'bit',
            'varbit',
            'name',
            'tsvector',
            'int4multirange',
            'mood',
        ] as $typeName) {
            yield $typeName => [$typeName, type_string()];
        }

        yield '_int4' => ['_int4', type_list(type_optional(type_integer()))];
        yield '_text' => ['_text', type_list(type_optional(type_string()))];
        yield '_timestamptz' => ['_timestamptz', type_list(type_optional(type_datetime()))];
        yield '_numeric' => ['_numeric', type_list(type_optional(type_numeric_string()))];
        yield '_xml' => ['_xml', type_list(type_optional(type_xml()))];
        yield '_interval' => ['_interval', type_list(type_optional(type_string()))];
        yield '_point' => ['_point', type_list(type_optional(type_string()))];
        yield '_record' => ['_record', type_list(type_optional(type_string()))];
        yield '_mood' => ['_mood', type_list(type_optional(type_string()))];
    }

    /**
     * Every type name with a literal in the wire form that PostgreSQL hands to PHP.
     *
     * @return Generator<string, array{string, string}>
     */
    public static function provide_postgresql_types_with_a_wire_value(): Generator
    {
        yield 'int2' => ['int2', '42'];
        yield 'int4' => ['int4', '42'];
        yield 'int8' => ['int8', '42'];
        yield 'oid' => ['oid', '42'];
        yield 'float4' => ['float4', '1.5'];
        yield 'float8' => ['float8', '1.5'];
        yield 'numeric' => ['numeric', '10.50'];
        yield 'bool' => ['bool', 't'];
        yield 'text' => ['text', 'abc'];
        yield 'varchar' => ['varchar', 'abc'];
        yield 'bpchar' => ['bpchar', 'abc'];
        yield 'bytea' => ['bytea', '\x68656c6c6f'];
        yield 'date' => ['date', '2026-01-01'];
        yield 'time' => ['time', '12:34:56'];
        yield 'timetz' => ['timetz', '12:34:56+02'];
        yield 'interval' => ['interval', '1 day 01:30:00'];
        yield 'timestamp' => ['timestamp', '2026-01-01 10:00:00'];
        yield 'timestamptz' => ['timestamptz', '2026-01-01 10:00:00+00:00'];
        yield 'uuid' => ['uuid', '123e4567-e89b-12d3-a456-426614174000'];
        yield 'json' => ['json', '{"a":1}'];
        yield 'jsonb' => ['jsonb', '{"a":1}'];
        yield 'xml' => ['xml', '<a>b</a>'];
        yield 'inet' => ['inet', '192.168.1.1'];
        yield 'cidr' => ['cidr', '10.0.0.0/8'];
        yield 'macaddr' => ['macaddr', '08:00:2b:01:02:03'];
        yield 'money' => ['money', '$12.50'];
        yield 'int4range' => ['int4range', '[1,10)'];
        yield 'daterange' => ['daterange', '[2026-01-01,2026-02-01)'];
        yield 'a pg enum reports its own name' => ['mood', 'happy'];
        yield '_int4' => ['_int4', '{1,2}'];
        yield '_text' => ['_text', '{a,b}'];
        yield '_bool' => ['_bool', '{t,f}'];
        yield '_text with a NULL element' => ['_text', '{NULL,a}'];
        yield '_int4 with a NULL element' => ['_int4', '{1,NULL}'];
        yield 'point' => ['point', '(1,2)'];
        yield '_point' => ['_point', '{"(1,2)"}'];
    }

    /**
     * @return Generator<string, array{string}>
     */
    public static function provide_states_only_the_query_can_cause(): Generator
    {
        yield 'undefined table' => ['42P01'];
        yield 'undefined column' => ['42703'];
        yield 'undefined function' => ['42883'];
        yield 'undefined object' => ['42704'];
        yield 'insufficient privilege' => ['42501'];
    }

    protected function setUp(): void
    {
        if (!extension_loaded('pg_query')) {
            static::markTestSkipped(
                'pg_query extension is not loaded. For local development use `nix-shell --arg with-pg-query-ext true`',
            );
        }
    }

    /**
     * @param Type<mixed> $expected
     */
    #[DataProvider('provide_postgresql_types_with_their_flow_type')]
    public function test_every_postgresql_type_becomes_a_nullable_definition_of_its_flow_type(
        string $typeName,
        Type $expected,
    ): void {
        static::assertEquals(
            schema(definition_from_type('value', $expected, nullable: true)),
            new ResultSchema()->of(
                new SpyClient(converters: ValueConverters::create())->willDescribe(ColumnMother::of([
                    'value' => $typeName,
                ])),
                ReadQuery::of('SELECT value FROM t', self::class),
                [],
                self::class,
            ),
        );
    }

    #[DataProvider('provide_postgresql_types_with_a_wire_value')]
    public function test_the_value_that_the_client_reads_is_valid_for_the_flow_type(
        string $typeName,
        string $wireValue,
    ): void {
        $converters = ValueConverters::create();
        $flowType = new ResultSchema()->of(
            new SpyClient(converters: $converters)->willDescribe(ColumnMother::of(['value' => $typeName])),
            ReadQuery::of('SELECT value FROM t', self::class),
            [],
            self::class,
        )->get('value')->type();

        static::assertTrue($flowType->isValid($flowType->cast(
            $converters->forTypeName($typeName)->fromDatabase($wireValue),
        )));
    }

    public function test_a_multi_dimensional_array_column_is_typed_one_dimensional(): void
    {
        // The element type admits null because a pg array may hold SQL NULLs.
        static::assertEquals(
            type_list(type_optional(type_integer())),
            new ResultSchema()
                ->of(
                    new SpyClient(converters: ValueConverters::create())->willDescribe(ColumnMother::of([
                        'tags' => '_int4',
                    ])),
                    ReadQuery::of('SELECT tags FROM t', self::class),
                    [],
                    self::class,
                )
                ->findDefinition('tags')
                ?->type(),
        );
    }

    public function test_a_registered_converter_of_the_client_gives_the_flow_type(): void
    {
        static::assertEquals(
            schema(
                definition_from_type('tags', type_map(type_string(), type_optional(type_string())), nullable: true),
                definition_from_type('mood', type_enum(Mood::class), nullable: true),
                definition_from_type('moods', type_list(type_optional(type_enum(Mood::class))), nullable: true),
                definition_from_type('price', type_float(), nullable: true),
                definition_from_type('prices', type_list(type_optional(type_float())), nullable: true),
                definition_from_type('place', type_list(type_float()), nullable: true),
            ),
            new ResultSchema()->of(
                new SpyClient(converters: new ValueConverters([
                    new HstoreConverter(),
                    new MoodConverter(),
                    new MoneyAsFloatConverter(),
                    new PointConverter(),
                ]))->willDescribe(ColumnMother::of([
                    'tags' => 'hstore',
                    'mood' => 'mood',
                    'moods' => '_mood',
                    'price' => 'money',
                    'prices' => '_money',
                    'place' => 'point',
                ])),
                ReadQuery::of('SELECT * FROM t', self::class),
                [],
                self::class,
            ),
        );
    }

    public function test_a_refused_probe_becomes_a_schema_not_derivable_exception(): void
    {
        $refused = QueryException::executionFailed(
            'SELECT 1;;',
            PostgreSqlError::unknown('syntax error at or near ";"'),
        );

        try {
            new ResultSchema()->of(
                new SpyClient()->willRefuseDescribe($refused),
                ReadQuery::of('SELECT 1;;', self::class),
                [],
                self::class,
            );
            static::fail('a refused probe must not describe');
        } catch (SchemaNotDerivableException $e) {
            static::assertSame($refused, $e->getPrevious());
            static::assertStringContainsString(
                'PostgreSQL refused the zero-row probe of this query (Query execution failed',
                $e->getMessage(),
            );
            static::assertStringContainsString(
                'If the query runs as written, declare the schema with ->withSchema() to skip the probe.',
                $e->getMessage(),
            );
        }
    }

    public function test_a_rethrown_database_error_inside_an_open_transaction_rolls_back_to_the_savepoint(): void
    {
        $client = new SpyClient(
            transactionNestingLevel: 1,
        )->willRefuseDescribe(QueryException::executionFailed('SELECT id FROM t', PostgreSqlError::fromDiagnostics(
            '42P01',
            'relation "t" does not exist',
        )));

        try {
            new ResultSchema()->of($client, ReadQuery::of('SELECT id FROM t', self::class), [], self::class);
        } catch (QueryException) {
        }

        static::assertSame(['beginTransaction', 'describe', 'rollBack'], $client->calls);
    }

    #[DataProvider('provide_states_only_the_query_can_cause')]
    public function test_a_query_naming_a_missing_object_rethrows_the_database_error(string $state): void
    {
        $refused = QueryException::executionFailed('SELECT id FROM t', PostgreSqlError::fromDiagnostics($state, 'x'));

        try {
            new ResultSchema()->of(
                new SpyClient()->willRefuseDescribe($refused),
                ReadQuery::of('SELECT id FROM t', self::class),
                [],
                self::class,
            );
            static::fail('a refused probe must not describe');
        } catch (QueryException $e) {
            static::assertSame($refused, $e);
        }
    }

    public function test_a_refused_probe_inside_an_open_transaction_rolls_back_to_the_savepoint(): void
    {
        $client = new SpyClient(transactionNestingLevel: 1)->willRefuseDescribe(QueryException::executionFailed(
            'SELECT 1;;',
            PostgreSqlError::unknown('syntax error'),
        ));

        try {
            new ResultSchema()->of($client, ReadQuery::of('SELECT 1;;', self::class), [], self::class);
        } catch (SchemaNotDerivableException) {
        }

        static::assertSame(['beginTransaction', 'describe', 'rollBack'], $client->calls);
    }

    public function test_a_savepoint_wraps_the_probe_inside_an_open_transaction(): void
    {
        $nested = new SpyClient(transactionNestingLevel: 1)->willDescribe(ColumnMother::of(['id' => 'int8']));
        new ResultSchema()->of($nested, ReadQuery::of('SELECT id FROM t', self::class), [], self::class);

        // Rolled back, not committed: the probe is a read-only LIMIT 0, so discarding the savepoint
        // is equivalent and closes every failure path with one unconditional finally.
        static::assertSame(['beginTransaction', 'describe', 'rollBack'], $nested->calls);

        $topLevel = new SpyClient()->willDescribe(ColumnMother::of(['id' => 'int8']));
        new ResultSchema()->of($topLevel, ReadQuery::of('SELECT id FROM t', self::class), [], self::class);

        static::assertSame(['describe'], $topLevel->calls);
    }

    public function test_a_savepoint_is_released_when_describe_throws_something_other_than_a_query_exception(): void
    {
        $client = new SpyClient(transactionNestingLevel: 1)->willThrowFromDescribe(
            new RuntimeException('parser blew up'),
        );

        try {
            new ResultSchema()->of($client, ReadQuery::of('SELECT id FROM t', self::class), [], self::class);
            static::fail('the throwable should propagate');
        } catch (RuntimeException $e) {
            static::assertSame('parser blew up', $e->getMessage());
        }

        static::assertSame(['beginTransaction', 'describe', 'rollBack'], $client->calls);
    }

    public function test_duplicate_output_names_collapse_last_wins(): void
    {
        $schema = new ResultSchema()->of(
            new SpyClient()->willDescribe([ColumnMother::pair('a', 'int8'), ColumnMother::pair('a', 'text')]),
            ReadQuery::of('SELECT id AS a, label AS a FROM t', self::class),
            [],
            self::class,
        );

        static::assertSame(['a'], $schema->names());
        static::assertEquals(type_string(), $schema->findDefinition('a')?->type());
    }

    public function test_the_probe_never_receives_the_callers_values(): void
    {
        $client = new SpyClient()->willDescribe(ColumnMother::of(['id' => 'int8']));

        new ResultSchema()->of(
            $client,
            ReadQuery::of('SELECT id FROM t WHERE id > $1', self::class),
            [42],
            self::class,
        );

        static::assertSame([[42]], $client->describeParameters);
    }
}
