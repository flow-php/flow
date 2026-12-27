<?php

declare(strict_types=1);

namespace Flow\ETL\Adapter\ClickHouse\Tests\Unit\IO\Extractor;

use Flow\ClickHouse\Exception\QueryException;
use Flow\ClickHouse\Schema\TypesMap;
use Flow\ClickHouse\Tests\Double\ScriptedTransport;
use Flow\ETL\Adapter\ClickHouse\IO\Extractor\ClickHouseStreamExtractor;
use Flow\ETL\Adapter\ClickHouse\IO\Extractor\DescribedQuery;
use Flow\ETL\Adapter\ClickHouse\Tests\Mother\ClientMother;
use Flow\ETL\Adapter\ClickHouse\Values\Schema\ClickHouseMetadata;
use Flow\ETL\Foundation\Exception\SchemaNotDerivableException;
use Flow\ETL\Tests\FlowTestCase;
use Flow\ETL\Values\Cardinality;
use PHPUnit\Framework\Attributes\TestWith;

use function Flow\ETL\DSL\int_schema;
use function Flow\ETL\DSL\json_schema;
use function Flow\ETL\DSL\schema;
use function Flow\ETL\DSL\string_schema;
use function Flow\Types\DSL\type_json;

use const INF;

final class DescribedQueryTest extends FlowTestCase
{
    public function test_a_failure_of_the_server_is_not_changed_and_not_kept(): void
    {
        $error = QueryException::refused(404, 'Code: 60. DB::Exception: Unknown table.', 'SELECT id FROM t', null);
        $query = new DescribedQuery(ClientMother::on(new ScriptedTransport()
            ->willRefuse($error)
            ->willDescribe([[
                'name' => 'id',
                'type' => 'UInt8',
            ]])), 'SELECT id FROM t', [], ClickHouseStreamExtractor::class);

        try {
            $query->schema();
            static::fail('The failure was hidden.');
        } catch (QueryException $e) {
            static::assertSame($error, $e);
        }

        static::assertEquals(schema(int_schema('id', metadata: ClickHouseMetadata::type('UInt8'))), $query->schema());
    }

    #[TestWith(['JSON', 'ClickHouse type "JSON" has no Flow type'])]
    #[TestWith([
        'DateTime64(9)',
        'ClickHouse type "DateTime64(9)" has more than 6 fractional digits, and Flow keeps at most 6',
    ])]
    #[TestWith([
        'Tuple(UInt8, String)',
        'ClickHouse type "Tuple(UInt8, String)" has the element "UInt8" without a name, and Flow needs a name for each tuple element',
    ])]
    #[TestWith([
        'Map(UUID, String)',
        'Flow type "uuid" cannot be the key of a map. Flow map keys are strings or integers',
    ])]
    #[TestWith(['Array(String', 'ClickHouse type "Array(String" is not a complete ClickHouse type'])]
    public function test_a_refused_type(string $type, string $reason): void
    {
        $transport = new ScriptedTransport()->willDescribe([
            ['name' => 'id', 'type' => 'UInt8'],
            ['name' => 'payload', 'type' => $type],
        ]);

        $this->expectException(SchemaNotDerivableException::class);
        $this->expectExceptionMessageIs(
            ClickHouseStreamExtractor::class
            . ' cannot describe what it will produce before producing it: column "payload": '
            . $reason
            . '. Declare the schema with ->withSchema().',
        );

        new DescribedQuery(
            ClientMother::on($transport),
            'SELECT * FROM t',
            [],
            ClickHouseStreamExtractor::class,
        )->schema();
    }

    public function test_a_refusal_is_the_same_object_on_each_call(): void
    {
        $transport = new ScriptedTransport()->willDescribe([['name' => 'payload', 'type' => 'JSON']]);
        $query = new DescribedQuery(
            ClientMother::on($transport),
            'SELECT * FROM t',
            [],
            ClickHouseStreamExtractor::class,
        );
        $refusals = [];

        foreach ([1, 2] as $_) {
            try {
                $query->schema();
            } catch (SchemaNotDerivableException $refusal) {
                $refusals[] = $refusal;
            }
        }

        static::assertCount(2, $refusals);
        static::assertSame($refusals[0], $refusals[1]);
        static::assertSame(['describe'], $transport->calls);
    }

    #[TestWith(['UInt64', ['clickhouse_column_type' => 'UInt64']])]
    #[TestWith(['Nullable(UInt64)', ['clickhouse_column_type' => 'Nullable(UInt64)']])]
    #[TestWith([
        'Decimal(18, 4)',
        [
            'clickhouse_column_precision' => 18,
            'clickhouse_column_scale' => 4,
        ],
    ])]
    #[TestWith(['LowCardinality(String)', ['clickhouse_column_type' => 'LowCardinality(String)']])]
    #[TestWith(['FixedString(4)', ['clickhouse_column_type' => 'FixedString(4)']])]
    #[TestWith(["Enum8('a' = 1, 'b' = 2)", ['clickhouse_column_type' => "Enum8('a' = 1, 'b' = 2)"]])]
    #[TestWith(['DateTime64(3)', ['clickhouse_column_type' => 'DateTime64(3)']])]
    #[TestWith(['Float32', ['clickhouse_column_type' => 'Float32']])]
    #[TestWith(['UInt32', ['clickhouse_column_type' => 'UInt32']])]
    #[TestWith(['Int64', []])]
    #[TestWith(['Date32', []])]
    #[TestWith(['UUID', []])]
    public function test_the_metadata_of_a_column(string $type, array $metadata): void
    {
        static::assertEquals(
            $metadata,
            new DescribedQuery(
                ClientMother::on(new ScriptedTransport()->willDescribe([['name' => 'c', 'type' => $type]])),
                'SELECT c FROM t',
                [],
                ClickHouseStreamExtractor::class,
            )
                ->schema()
                ->get('c')
                ->metadata()
                ->normalize(),
        );
    }

    public function test_an_override_of_the_types_map_of_the_client(): void
    {
        static::assertEquals(
            schema(json_schema('payload', nullable: true, metadata: ClickHouseMetadata::type('Nullable(JSON)'))),
            new DescribedQuery(
                ClientMother::on(
                    new ScriptedTransport()->willDescribe([['name' => 'payload', 'type' => 'Nullable(JSON)']]),
                    new TypesMap(['JSON' => type_json()]),
                ),
                'SELECT * FROM t',
                [],
                ClickHouseStreamExtractor::class,
            )->schema(),
        );
    }

    public function test_many_calls_describe_once(): void
    {
        $columns = [['name' => 'id', 'type' => 'UInt8']];
        $transport = new ScriptedTransport()->willDescribe($columns);
        $query = new DescribedQuery(
            ClientMother::on($transport),
            'SELECT id FROM t WHERE id > {min:UInt8}',
            ['min' => 1],
            ClickHouseStreamExtractor::class,
        );

        static::assertSame($columns, $query->columns());
        static::assertSame($query->schema(), $query->schema());
        static::assertSame($columns, $query->columns());
        static::assertSame(['describe'], $transport->calls);
        static::assertSame(
            [['sql' => 'SELECT id FROM t WHERE id > {min:UInt8}', 'parameters' => ['min' => 1]]],
            $transport->queries,
        );
    }

    /**
     * @param list<int> $estimates
     */
    #[TestWith([[1000], null, new Cardinality(estimate: 1000, relativeError: INF)])]
    #[TestWith([[1000], 10, new Cardinality(atMost: 10, estimate: 10, relativeError: INF)])]
    #[TestWith([[1000], 2000, new Cardinality(atMost: 2000, estimate: 1000, relativeError: INF)])]
    #[TestWith([[], null, new Cardinality()])]
    #[TestWith([[], 10, new Cardinality(atMost: 10)])]
    #[TestWith([[1000, 1000], null, new Cardinality()])]
    #[TestWith([[1000, 1000], 10, new Cardinality(atMost: 10)])]
    public function test_rows(array $estimates, ?int $maximum, Cardinality $expected): void
    {
        $transport = new ScriptedTransport()->willEstimate(...$estimates);

        static::assertEquals(
            $expected,
            new DescribedQuery(
                ClientMother::on($transport),
                'SELECT id FROM t WHERE id > {min:UInt8}',
                ['min' => 1],
                ClickHouseStreamExtractor::class,
            )->rows($maximum),
        );
        static::assertSame(
            [['sql' => 'EXPLAIN ESTIMATE SELECT id FROM t WHERE id > {min:UInt8}', 'parameters' => ['min' => 1]]],
            $transport->queries,
        );
    }

    public function test_schema_is_nullable_only_for_a_nullable_type(): void
    {
        static::assertEquals(
            schema(
                string_schema('a', nullable: true),
                string_schema(
                    'b',
                    nullable: true,
                    metadata: ClickHouseMetadata::type('LowCardinality(Nullable(String))'),
                ),
                string_schema('c'),
                string_schema('d', metadata: ClickHouseMetadata::type('LowCardinality(String)')),
            ),
            new DescribedQuery(
                ClientMother::on(new ScriptedTransport()->willDescribe([
                    ['name' => 'a', 'type' => 'Nullable(String)'],
                    ['name' => 'b', 'type' => 'LowCardinality(Nullable(String))'],
                    ['name' => 'c', 'type' => 'String'],
                    ['name' => 'd', 'type' => 'LowCardinality(String)'],
                ])),
                'SELECT * FROM t',
                [],
                ClickHouseStreamExtractor::class,
            )->schema(),
        );
    }
}
