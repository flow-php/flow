<?php

declare(strict_types=1);

namespace Flow\ETL\Adapter\PostgreSql\Tests\Unit\IO\Extractor;

use Flow\ETL\Adapter\PostgreSql\Tests\Double\SpyClient;
use Flow\ETL\Adapter\PostgreSql\Tests\Mother\ColumnMother;
use Flow\ETL\Foundation\Exception\InvalidArgumentException;
use Flow\ETL\IO\Extractor\Criteria;
use Flow\ETL\IO\Extractor\Signal;
use Flow\ETL\Tests\FlowTestCase;
use Flow\ETL\Values\Rows;

use function array_map;
use function array_slice;
use function Flow\ETL\Adapter\PostgreSql\from_pgsql_stream;
use function Flow\ETL\DSL\flow_context;
use function Flow\ETL\DSL\int_schema;
use function Flow\ETL\DSL\schema;
use function iterator_to_array;
use function range;

final class PostgreSqlStreamExtractorTest extends FlowTestCase
{
    public function test_a_criteria_limit_below_the_maximum_streams_the_limit(): void
    {
        $client = new SpyClient()
            ->willDescribe(ColumnMother::of(['id' => 'int8']))
            ->willStreamRows([['id' => '1'], ['id' => '2']]);

        self::assertExtractedRowsCount(
            2,
            from_pgsql_stream($client, 'SELECT id FROM t ORDER BY id')->withMaximum(5),
            criteria: new Criteria(2),
        );
        static::assertSame([2, 0], array_slice($client->streamQueries[0]['parameters'], -2));
    }

    public function test_a_declared_schema_runs_no_describe(): void
    {
        $client = new SpyClient()->willStreamRows([['id' => '1']]);

        self::assertExtractedRowsCount(
            1,
            from_pgsql_stream($client, 'SELECT id FROM t')->withSchema(schema(int_schema('id'))),
        );
        static::assertSame(['stream'], $client->calls);
    }

    public function test_extract_describes_before_it_streams_and_never_explains(): void
    {
        $client = new SpyClient()
            ->willDescribe(ColumnMother::of(['id' => 'int8']))
            ->willStreamRows([['id' => '1']]);

        self::assertExtractedRowsCount(1, from_pgsql_stream($client, 'SELECT id FROM t'));
        static::assertSame(['describe', 'stream'], $client->calls);
        static::assertSame([], $client->explained);
    }

    public function test_extract_streams_the_plain_query_with_the_callers_parameters(): void
    {
        $client = new SpyClient()
            ->willDescribe(ColumnMother::of(['id' => 'int8']))
            ->willStreamRows([['id' => '1']]);

        self::assertExtractedRowsCount(1, from_pgsql_stream($client, 'SELECT id FROM t WHERE id > $1', [0]));
        static::assertSame([['sql' => 'SELECT id FROM t WHERE id > $1', 'parameters' => [0]]], $client->streamQueries);
    }

    public function test_extract_yields_full_batches_and_a_short_tail(): void
    {
        $client = new SpyClient()
            ->willDescribe(ColumnMother::of(['id' => 'int8']))
            ->willStreamRows(array_map(static fn(int $id): array => ['id' => (string) $id], range(1, 5)));

        static::assertSame(
            [2, 2, 1],
            array_map(
                static fn(Rows $rows): int => $rows->count(),
                iterator_to_array(
                    from_pgsql_stream($client, 'SELECT id FROM t')
                        ->withBatchSize(2)
                        ->extract(flow_context()->backend(), new Criteria()),
                    false,
                ),
            ),
        );
    }

    public function test_extract_yields_nothing_for_an_empty_stream(): void
    {
        $client = new SpyClient()
            ->willDescribe(ColumnMother::of(['id' => 'int8']))
            ->willStreamRows([]);

        static::assertSame(
            [],
            iterator_to_array(from_pgsql_stream($client, 'SELECT id FROM t')->extract(
                flow_context()->backend(),
                new Criteria(),
            )),
        );
    }

    public function test_is_repeatable(): void
    {
        static::assertTrue(from_pgsql_stream(new SpyClient(), 'SELECT id FROM t')->isRepeatable());
    }

    public function test_stop_signal_ends_the_extraction(): void
    {
        $client = new SpyClient()
            ->willDescribe(ColumnMother::of(['id' => 'int8']))
            ->willStreamRows(array_map(static fn(int $id): array => ['id' => (string) $id], range(1, 5)));

        $extraction = from_pgsql_stream($client, 'SELECT id FROM t')
            ->withBatchSize(2)
            ->extract(flow_context()->backend(), new Criteria());

        static::assertSame(2, $extraction->current()->count());

        $extraction->send(Signal::STOP);

        static::assertFalse($extraction->valid());
    }

    public function test_with_maximum_streams_the_page_query_and_stops_at_the_maximum(): void
    {
        $client = new SpyClient()
            ->willDescribe(ColumnMother::of(['id' => 'int8']))
            ->willStreamRows(array_map(static fn(int $id): array => ['id' => (string) $id], range(1, 5)));

        static::assertSame(
            [2, 1],
            array_map(
                static fn(Rows $rows): int => $rows->count(),
                iterator_to_array(
                    from_pgsql_stream($client, 'SELECT id FROM t ORDER BY id', [7])
                        ->withBatchSize(2)
                        ->withMaximum(3)
                        ->extract(flow_context()->backend(), new Criteria()),
                    false,
                ),
            ),
        );
        static::assertSame(
            [['sql' => 'SELECT id FROM t ORDER BY id LIMIT $2 OFFSET $3', 'parameters' => [7, 3, 0]]],
            $client->streamQueries,
        );
    }

    public function test_with_batch_size_returns_the_same_extractor(): void
    {
        $extractor = from_pgsql_stream(new SpyClient(), 'SELECT id FROM t');

        static::assertSame($extractor, $extractor->withBatchSize(10));
    }

    public function test_with_maximum_returns_the_same_extractor(): void
    {
        $extractor = from_pgsql_stream(new SpyClient(), 'SELECT id FROM t');

        static::assertSame($extractor, $extractor->withMaximum(10));
    }

    public function test_with_maximum_validates_positive_value(): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessageIsOrContains('Maximum must be greater than 0, got 0');

        from_pgsql_stream(new SpyClient(), 'SELECT id FROM t')->withMaximum(0);
    }

    public function test_with_schema_returns_the_same_extractor(): void
    {
        $extractor = from_pgsql_stream(new SpyClient(), 'SELECT id FROM t');

        static::assertSame($extractor, $extractor->withSchema(schema(int_schema('id'))));
    }
}
