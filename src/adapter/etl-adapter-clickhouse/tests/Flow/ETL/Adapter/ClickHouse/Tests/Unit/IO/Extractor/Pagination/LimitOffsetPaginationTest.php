<?php

declare(strict_types=1);

namespace Flow\ETL\Adapter\ClickHouse\Tests\Unit\IO\Extractor\Pagination;

use Flow\ClickHouse\Tests\Double\ScriptedTransport;
use Flow\ETL\Adapter\ClickHouse\Tests\Mother\ClientMother;
use Flow\ETL\Foundation\Exception\RuntimeException;
use Flow\ETL\IO\Extractor\Criteria;
use Flow\ETL\IO\Extractor\Signal;
use Flow\ETL\Tests\FlowTestCase;
use PHPUnit\Framework\Attributes\TestWith;

use function Flow\ETL\Adapter\ClickHouse\clickhouse_pagination_key_asc;
use function Flow\ETL\Adapter\ClickHouse\clickhouse_pagination_key_desc;
use function Flow\ETL\Adapter\ClickHouse\clickhouse_pagination_key_set;
use function Flow\ETL\Adapter\ClickHouse\from_clickhouse_limit_offset;
use function Flow\ETL\DSL\flow_context;
use function Flow\ETL\DSL\int_schema;
use function Flow\ETL\DSL\schema;
use function iterator_to_array;

final class LimitOffsetPaginationTest extends FlowTestCase
{
    private const array COLUMNS = [['name' => 'id', 'type' => 'UInt8']];

    public function test_pages(): void
    {
        $columns = [['name' => 'a', 'type' => 'UInt8'], ['name' => 'b', 'type' => 'UInt8']];
        $transport = new ScriptedTransport()
            ->willDescribe($columns)
            ->willStream($columns, [['a' => 1, 'b' => 2], ['a' => 1, 'b' => 1], ['a' => 2, 'b' => 1]])
            ->willStream($columns, [['a' => 2, 'b' => 1]]);
        $sql =
            "SELECT * FROM (SELECT a, b FROM t WHERE a > {min:UInt8}\n)"
            . ' ORDER BY `a` ASC, `b` DESC LIMIT {flow_limit:UInt64} OFFSET {flow_offset:UInt64}';

        self::assertExtractedRowsCount(
            3,
            from_clickhouse_limit_offset(
                ClientMother::on($transport),
                'SELECT a, b FROM t WHERE a > {min:UInt8};',
                clickhouse_pagination_key_set(clickhouse_pagination_key_asc('a'), clickhouse_pagination_key_desc('b')),
                ['min' => 0],
            )->withBatchSize(2),
        );
        static::assertSame([
            ['sql' => $sql, 'parameters' => ['min' => 0, 'flow_limit' => 3, 'flow_offset' => 0]],
            ['sql' => $sql, 'parameters' => ['min' => 0, 'flow_limit' => 3, 'flow_offset' => 2]],
        ], [$transport->queries[1], $transport->queries[2]]);
        static::assertSame(['describe', 'stream', 'stream'], $transport->calls);
    }

    public function test_a_null_key_is_refused(): void
    {
        $columns = [['name' => 'id', 'type' => 'Nullable(UInt8)']];

        $this->expectException(RuntimeException::class);
        $this->expectExceptionMessageIs(
            'Pagination requires non-null keys, but a row has NULL in the key column(s) "id"; filter them out with IS NOT NULL or choose non-null keys',
        );

        self::assertExtractedRowsCount(0, from_clickhouse_limit_offset(ClientMother::on(new ScriptedTransport()
            ->willDescribe($columns)
            ->willStream($columns, [
                ['id' => 1],
                ['id' => null],
            ])), 'SELECT id FROM t', clickhouse_pagination_key_set(clickhouse_pagination_key_asc('id'))));
    }

    public function test_a_declared_schema_still_describes_once_for_the_key_types(): void
    {
        $transport = new ScriptedTransport()->willDescribe([
            ['name' => 'id', 'type' => 'UInt8'],
            ['name' => 'payload', 'type' => 'JSON'],
        ])->willStream(self::COLUMNS, [['id' => 1, 'payload' => []]]);
        $schema = schema(int_schema('id'));
        $extractor = from_clickhouse_limit_offset(
            ClientMother::on($transport),
            'SELECT * FROM t',
            clickhouse_pagination_key_set(clickhouse_pagination_key_asc('id')),
        )->withSchema($schema);

        static::assertSame($schema, $extractor->schema());
        self::assertExtractedRowsCount(1, $extractor);
        static::assertSame(['describe', 'stream'], $transport->calls);
    }

    public function test_a_page_that_does_not_start_at_the_expected_key(): void
    {
        $transport = new ScriptedTransport()
            ->willDescribe(self::COLUMNS)
            ->willStream(self::COLUMNS, [['id' => 1], ['id' => 2]])
            ->willStream(self::COLUMNS, [['id' => 3]]);

        $this->expectException(RuntimeException::class);
        $this->expectExceptionMessageIsOrContains(
            'Pagination expected the next page to start at the key (id = 2), but it did not.',
        );

        self::assertExtractedRowsCount(
            0,
            from_clickhouse_limit_offset(
                ClientMother::on($transport),
                'SELECT id FROM t',
                clickhouse_pagination_key_set(clickhouse_pagination_key_asc('id')),
            )->withBatchSize(1),
        );
    }

    /**
     * @param list<list<array{id: int}>> $pages
     */
    #[TestWith([[[['id' => 1], ['id' => 1], ['id' => 2]]]])]
    #[TestWith([[[['id' => 1], ['id' => 2], ['id' => 2]]]])]
    #[TestWith([[[['id' => 1], ['id' => 2], ['id' => 3]], [['id' => 3], ['id' => 3]]]])]
    public function test_a_tie(array $pages): void
    {
        $transport = new ScriptedTransport()->willDescribe(self::COLUMNS);

        foreach ($pages as $page) {
            $transport->willStream(self::COLUMNS, $page);
        }

        $this->expectException(RuntimeException::class);
        $this->expectExceptionMessageIsOrContains('Pagination requires unique keys, but two rows share the key (id = ');

        self::assertExtractedRowsCount(
            0,
            from_clickhouse_limit_offset(
                ClientMother::on($transport),
                'SELECT id FROM t',
                clickhouse_pagination_key_set(clickhouse_pagination_key_asc('id')),
            )->withBatchSize(2),
        );
    }

    public function test_an_exact_multiple_ends_without_an_empty_page(): void
    {
        $transport = new ScriptedTransport()
            ->willDescribe(self::COLUMNS)
            ->willStream(self::COLUMNS, [['id' => 1], ['id' => 2], ['id' => 3]])
            ->willStream(self::COLUMNS, [['id' => 3], ['id' => 4]]);

        self::assertExtractedRowsCount(
            4,
            from_clickhouse_limit_offset(
                ClientMother::on($transport),
                'SELECT id FROM t',
                clickhouse_pagination_key_set(clickhouse_pagination_key_asc('id')),
            )->withBatchSize(2),
        );
        static::assertSame(['describe', 'stream', 'stream'], $transport->calls);
    }

    public function test_an_empty_result_yields_nothing(): void
    {
        $transport = new ScriptedTransport()
            ->willDescribe(self::COLUMNS)
            ->willStream(self::COLUMNS, []);

        static::assertSame(
            [],
            iterator_to_array(from_clickhouse_limit_offset(
                ClientMother::on($transport),
                'SELECT id FROM t',
                clickhouse_pagination_key_set(clickhouse_pagination_key_asc('id')),
            )->extract(flow_context()->backend(), new Criteria())),
        );
        static::assertSame(['describe', 'stream'], $transport->calls);
    }

    public function test_stop_signal_sends_no_further_page(): void
    {
        $transport = new ScriptedTransport()
            ->willDescribe(self::COLUMNS)
            ->willStream(self::COLUMNS, [['id' => 1], ['id' => 2]]);
        $extraction = from_clickhouse_limit_offset(
            ClientMother::on($transport),
            'SELECT id FROM t',
            clickhouse_pagination_key_set(clickhouse_pagination_key_asc('id')),
        )
            ->withBatchSize(1)
            ->extract(flow_context()->backend(), new Criteria());

        static::assertSame(1, $extraction->current()->count());

        $extraction->send(Signal::STOP);

        static::assertFalse($extraction->valid());
        static::assertSame(['describe', 'stream'], $transport->calls);
    }

    #[TestWith([3, null])]
    #[TestWith([null, 3])]
    #[TestWith([3, 5])]
    #[TestWith([5, 3])]
    public function test_the_smaller_limit_shortens_the_last_page(?int $maximum, ?int $limit): void
    {
        $transport = new ScriptedTransport()
            ->willDescribe(self::COLUMNS)
            ->willStream(self::COLUMNS, [['id' => 1], ['id' => 2], ['id' => 3]])
            ->willStream(self::COLUMNS, [['id' => 3], ['id' => 4]]);
        $extractor = from_clickhouse_limit_offset(
            ClientMother::on($transport),
            'SELECT id FROM t',
            clickhouse_pagination_key_set(clickhouse_pagination_key_asc('id')),
        )->withBatchSize(2);

        if ($maximum !== null) {
            $extractor->withMaximum($maximum);
        }

        self::assertExtractedRowsCount(3, $extractor, criteria: new Criteria($limit));
        static::assertSame([3, 2], [
            $transport->queries[1]['parameters']['flow_limit'],
            $transport->queries[2]['parameters']['flow_limit'],
        ]);
        static::assertSame(['describe', 'stream', 'stream'], $transport->calls);
    }
}
