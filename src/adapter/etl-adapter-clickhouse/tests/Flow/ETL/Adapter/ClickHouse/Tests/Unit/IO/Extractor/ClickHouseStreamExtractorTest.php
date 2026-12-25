<?php

declare(strict_types=1);

namespace Flow\ETL\Adapter\ClickHouse\Tests\Unit\IO\Extractor;

use Flow\ClickHouse\Tests\Double\ScriptedTransport;
use Flow\ETL\Adapter\ClickHouse\Tests\Mother\ClientMother;
use Flow\ETL\Foundation\Exception\InvalidArgumentException;
use Flow\ETL\Foundation\Exception\SchemaNotDerivableException;
use Flow\ETL\IO\Extractor\Criteria;
use Flow\ETL\IO\Extractor\Signal;
use Flow\ETL\Tests\FlowTestCase;
use Flow\ETL\Values\Cardinality;
use Flow\ETL\Values\Rows;
use PHPUnit\Framework\Attributes\TestWith;

use function array_map;
use function array_sum;
use function Flow\ETL\Adapter\ClickHouse\from_clickhouse_stream;
use function Flow\ETL\DSL\flow_context;
use function Flow\ETL\DSL\int_schema;
use function Flow\ETL\DSL\schema;
use function Flow\ETL\DSL\string_schema;
use function iterator_to_array;

use const INF;

final class ClickHouseStreamExtractorTest extends FlowTestCase
{
    private const array COLUMNS = [['name' => 'id', 'type' => 'UInt8']];

    private const array FIVE_ROWS = [['id' => 1], ['id' => 2], ['id' => 3], ['id' => 4], ['id' => 5]];

    public function test_a_declared_schema_runs_no_describe(): void
    {
        $transport = new ScriptedTransport()->willStream([
            ['name' => 'id', 'type' => 'UInt8'],
            ['name' => 'payload', 'type' => 'JSON'],
            ['name' => 'name', 'type' => 'String'],
        ], [['id' => 1, 'payload' => [], 'name' => 'a']]);
        $schema = schema(string_schema('name'), int_schema('id'));
        $extractor = from_clickhouse_stream(ClientMother::on($transport), 'SELECT * FROM t')->withSchema($schema);

        static::assertSame(
            [[['name' => 'a', 'id' => 1]]],
            array_map(
                static fn(Rows $rows): array => $rows->toArray(),
                iterator_to_array($extractor->extract(flow_context()->backend(), new Criteria()), false),
            ),
        );
        static::assertSame($schema, $extractor->schema());
        static::assertSame(['stream'], $transport->calls);
    }

    public function test_a_refused_type_stops_the_extraction_before_the_stream(): void
    {
        $transport = new ScriptedTransport()->willDescribe([['name' => 'payload', 'type' => 'JSON']]);

        try {
            from_clickhouse_stream(ClientMother::on($transport), 'SELECT payload FROM t')
                ->extract(flow_context()->backend(), new Criteria())
                ->current();
            static::fail('The type was accepted.');
        } catch (SchemaNotDerivableException) {
            static::assertSame(['describe'], $transport->calls);
        }
    }

    public function test_batch_size(): void
    {
        $extractor = from_clickhouse_stream(ClientMother::any(), 'SELECT id FROM t');

        static::assertSame(1_000, $extractor->batchSize());
        static::assertSame($extractor, $extractor->withBatchSize(10));
        static::assertSame(10, $extractor->batchSize());
    }

    public function test_extract_describes_before_it_streams_the_plain_query_with_the_parameters(): void
    {
        $transport = new ScriptedTransport()
            ->willDescribe(self::COLUMNS)
            ->willStream(self::COLUMNS, [['id' => 1]]);
        $query = ['sql' => 'SELECT id FROM t WHERE id > {min:UInt8}', 'parameters' => ['min' => 0]];

        self::assertExtractedRowsCount(
            1,
            from_clickhouse_stream(ClientMother::on($transport), $query['sql'], $query['parameters'])->withMaximum(5),
        );
        static::assertSame(['describe', 'stream'], $transport->calls);
        static::assertSame([$query, $query], $transport->queries);
    }

    public function test_extract_yields_full_batches_and_a_short_tail(): void
    {
        $transport = new ScriptedTransport()
            ->willDescribe(self::COLUMNS)
            ->willStream(self::COLUMNS, self::FIVE_ROWS);

        static::assertSame(
            [2, 2, 1],
            array_map(
                static fn(Rows $rows): int => $rows->count(),
                iterator_to_array(
                    from_clickhouse_stream(ClientMother::on($transport), 'SELECT id FROM t')
                        ->withBatchSize(2)
                        ->extract(flow_context()->backend(), new Criteria()),
                    false,
                ),
            ),
        );
        static::assertSame(0, $transport->destroyedStreams);
    }

    public function test_extract_yields_nothing_for_an_empty_stream(): void
    {
        static::assertSame(
            [],
            iterator_to_array(from_clickhouse_stream(
                ClientMother::on(
                    new ScriptedTransport()
                        ->willDescribe(self::COLUMNS)
                        ->willStream(self::COLUMNS, []),
                ),
                'SELECT id FROM t',
            )->extract(flow_context()->backend(), new Criteria())),
        );
    }

    public function test_is_repeatable(): void
    {
        static::assertTrue(from_clickhouse_stream(ClientMother::any(), 'SELECT id FROM t')->isRepeatable());
    }

    public function test_statistics(): void
    {
        $transport = new ScriptedTransport()
            ->willEstimate(1000)
            ->willEstimate(1000);
        $extractor = from_clickhouse_stream(ClientMother::on($transport), 'SELECT id FROM t')->withMaximum(10);

        static::assertEquals(
            new Cardinality(atMost: 10, estimate: 10, relativeError: INF),
            $extractor->statistics()->rows,
        );
        static::assertSame($extractor->statistics(), $extractor->statistics());
        static::assertSame(['stream'], $transport->calls);
        static::assertEquals(
            new Cardinality(atMost: 2_000, estimate: 1_000, relativeError: INF),
            $extractor->withMaximum(2_000)->statistics()->rows,
        );
    }

    public function test_stop_signal_closes_the_stream(): void
    {
        $transport = new ScriptedTransport()
            ->willDescribe(self::COLUMNS)
            ->willStream(self::COLUMNS, self::FIVE_ROWS);
        $extraction = from_clickhouse_stream(ClientMother::on($transport), 'SELECT id FROM t')
            ->withBatchSize(2)
            ->extract(flow_context()->backend(), new Criteria());

        static::assertSame(2, $extraction->current()->count());

        $extraction->send(Signal::STOP);

        static::assertFalse($extraction->valid());
        static::assertSame(2, $transport->readRows);
        static::assertSame(1, $transport->destroyedStreams);
    }

    /**
     * @param list<int> $batches
     */
    #[TestWith([3, null, [2, 1]])]
    #[TestWith([null, 3, [2, 1]])]
    #[TestWith([5, 2, [2]])]
    #[TestWith([1, 2, [1]])]
    #[TestWith([4, 4, [2, 2]])]
    public function test_the_smaller_limit_closes_the_stream(?int $maximum, ?int $limit, array $batches): void
    {
        $transport = new ScriptedTransport()
            ->willDescribe(self::COLUMNS)
            ->willStream(self::COLUMNS, self::FIVE_ROWS);
        $extractor = from_clickhouse_stream(ClientMother::on($transport), 'SELECT id FROM t')->withBatchSize(2);

        if ($maximum !== null) {
            $extractor->withMaximum($maximum);
        }

        static::assertSame($batches, array_map(
            static fn(Rows $rows): int => $rows->count(),
            iterator_to_array($extractor->extract(flow_context()->backend(), new Criteria($limit)), false),
        ));
        static::assertSame(array_sum($batches), $transport->readRows);
        static::assertSame(1, $transport->destroyedStreams);
    }

    public function test_with_maximum_returns_the_same_extractor(): void
    {
        $extractor = from_clickhouse_stream(ClientMother::any(), 'SELECT id FROM t');

        static::assertSame($extractor, $extractor->withMaximum(1));
    }

    #[TestWith([0])]
    #[TestWith([-1])]
    public function test_with_maximum_validates_positive_value(int $maximum): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessageIs('Maximum must be greater than 0, got ' . $maximum);

        from_clickhouse_stream(ClientMother::any(), 'SELECT id FROM t')->withMaximum($maximum);
    }

    public function test_with_schema_returns_the_same_extractor(): void
    {
        $extractor = from_clickhouse_stream(ClientMother::any(), 'SELECT id FROM t');

        static::assertSame($extractor, $extractor->withSchema(schema(int_schema('id'))));
    }
}
