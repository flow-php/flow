<?php

declare(strict_types=1);

namespace Flow\ETL\Adapter\ClickHouse\Tests\Unit\IO\Extractor;

use Flow\ClickHouse\Tests\Double\ScriptedTransport;
use Flow\ETL\Adapter\ClickHouse\IO\Extractor\ClickHousePagedExtractor;
use Flow\ETL\Adapter\ClickHouse\IO\Extractor\Pagination\KeySetPagination;
use Flow\ETL\Adapter\ClickHouse\IO\Extractor\Pagination\LimitOffsetPagination;
use Flow\ETL\Adapter\ClickHouse\Tests\Mother\ClientMother;
use Flow\ETL\Foundation\Exception\InvalidArgumentException;
use Flow\ETL\Foundation\Exception\SchemaNotDerivableException;
use Flow\ETL\Tests\FlowTestCase;
use Flow\ETL\Values\Cardinality;
use PHPUnit\Framework\Attributes\TestWith;

use function Flow\ETL\Adapter\ClickHouse\clickhouse_pagination_key_asc;
use function Flow\ETL\Adapter\ClickHouse\clickhouse_pagination_key_set;
use function Flow\ETL\Adapter\ClickHouse\from_clickhouse_key_set;
use function Flow\ETL\Adapter\ClickHouse\from_clickhouse_limit_offset;
use function Flow\ETL\DSL\int_schema;
use function Flow\ETL\DSL\schema;

use const INF;

final class ClickHousePagedExtractorTest extends FlowTestCase
{
    #[TestWith(['price', 'UInt8', 'Pagination key "price" is not a column of the query. The query returns: id.'])]
    #[TestWith([
        'id',
        'Float64',
        'Pagination key "id" has ClickHouse type "Float64". NaN has no place in a comparison, so rows could be lost. Choose another key.',
    ])]
    #[TestWith([
        'id',
        'Array(String)',
        'Pagination key "id" has ClickHouse type "Array(String)", and Flow cannot page by it. Choose another key.',
    ])]
    public function test_a_refused_key(string $key, string $type, string $message): void
    {
        $transport = new ScriptedTransport()->willDescribe([['name' => 'id', 'type' => $type]]);

        try {
            self::assertExtractedRowsCount(0, from_clickhouse_key_set(
                ClientMother::on($transport),
                'SELECT id FROM t',
                clickhouse_pagination_key_set(clickhouse_pagination_key_asc($key)),
            ));
            static::fail('The key was accepted.');
        } catch (InvalidArgumentException $e) {
            static::assertSame($message, $e->getMessage());
            static::assertSame(['describe'], $transport->calls);
        }
    }

    public function test_a_reserved_parameter_name(): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessageIsOrContains('The parameter name "flow_min" is reserved for pages.');

        from_clickhouse_key_set(
            ClientMother::any(),
            'SELECT id FROM t WHERE id > {flow_min:UInt8}',
            clickhouse_pagination_key_set(clickhouse_pagination_key_asc('id')),
            ['flow_min' => 1],
        );
    }

    public function test_settings_return_the_same_extractor(): void
    {
        $extractor = from_clickhouse_key_set(
            ClientMother::any(),
            'SELECT id FROM t',
            clickhouse_pagination_key_set(clickhouse_pagination_key_asc('id')),
        );

        static::assertTrue($extractor->isRepeatable());
        static::assertSame(1_000, $extractor->batchSize());
        static::assertSame($extractor, $extractor->withBatchSize(10));
        static::assertSame(10, $extractor->batchSize());
        static::assertSame($extractor, $extractor->withMaximum(1));
        static::assertSame($extractor, $extractor->withSchema(schema(int_schema('id'))));
    }

    public function test_statistics(): void
    {
        $extractor = from_clickhouse_key_set(
            ClientMother::on(
                new ScriptedTransport()
                    ->willEstimate(1000)
                    ->willEstimate(1000),
            ),
            'SELECT id FROM t',
            clickhouse_pagination_key_set(clickhouse_pagination_key_asc('id')),
        );

        static::assertEquals(new Cardinality(estimate: 1_000, relativeError: INF), $extractor->statistics()->rows);
        static::assertSame($extractor->statistics(), $extractor->statistics());
        static::assertEquals(
            new Cardinality(atMost: 10, estimate: 10, relativeError: INF),
            $extractor->withMaximum(10)->statistics()->rows,
        );
    }

    public function test_with_maximum_validates_positive_value(): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessageIs('Maximum must be greater than 0, got 0');

        from_clickhouse_key_set(
            ClientMother::any(),
            'SELECT id FROM t',
            clickhouse_pagination_key_set(clickhouse_pagination_key_asc('id')),
        )->withMaximum(0);
    }

    public function test_both_paginations_read_the_same_rows(): void
    {
        $columns = [['name' => 'id', 'type' => 'UInt8']];
        $keySet = clickhouse_pagination_key_set(clickhouse_pagination_key_asc('id'));

        foreach ([new LimitOffsetPagination($keySet), new KeySetPagination($keySet)] as $pagination) {
            $transport = new ScriptedTransport()
                ->willDescribe($columns)
                ->willStream($columns, [['id' => 1], ['id' => 2], ['id' => 3]])
                ->willStream($columns, [['id' => 3]]);

            self::assertExtractedRowsCount(
                3,
                new ClickHousePagedExtractor(
                    ClientMother::on($transport),
                    'SELECT id FROM t',
                    $pagination,
                )->withBatchSize(2),
            );
            static::assertSame(['describe', 'stream', 'stream'], $transport->calls);
        }
    }

    public function test_dsl_functions_return_the_paged_extractor(): void
    {
        $client = ClientMother::on(new ScriptedTransport());
        $keySet = clickhouse_pagination_key_set(clickhouse_pagination_key_asc('id'));

        static::assertInstanceOf(ClickHousePagedExtractor::class, from_clickhouse_key_set(
            $client,
            'SELECT id FROM t',
            $keySet,
        ));
        static::assertInstanceOf(ClickHousePagedExtractor::class, from_clickhouse_limit_offset(
            $client,
            'SELECT id FROM t',
            $keySet,
        ));
    }

    public function test_a_column_without_a_flow_type_names_the_paged_extractor(): void
    {
        $columns = [['name' => 'id', 'type' => 'UInt8'], ['name' => 'shape', 'type' => 'Nope']];

        $this->expectException(SchemaNotDerivableException::class);
        $this->expectExceptionMessageIsOrContains('ClickHousePagedExtractor');

        from_clickhouse_key_set(
            ClientMother::on(new ScriptedTransport()->willDescribe($columns)),
            'SELECT id, shape FROM t',
            clickhouse_pagination_key_set(clickhouse_pagination_key_asc('id')),
        )->schema();
    }
}
