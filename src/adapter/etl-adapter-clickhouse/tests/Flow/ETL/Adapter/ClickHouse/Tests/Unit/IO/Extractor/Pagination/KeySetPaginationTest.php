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
use function Flow\ETL\Adapter\ClickHouse\from_clickhouse_key_set;
use function Flow\ETL\DSL\datetime_schema;
use function Flow\ETL\DSL\flow_context;
use function Flow\ETL\DSL\int_schema;
use function Flow\ETL\DSL\schema;
use function iterator_to_array;

final class KeySetPaginationTest extends FlowTestCase
{
    private const array COLUMNS = [['name' => 'id', 'type' => 'UInt8']];

    #[TestWith(['DateTime', '2024-10-27T00:30:42Z', '2024-10-27T00:30:42', "DateTime('UTC')"])]
    #[TestWith(["DateTime('Europe/Warsaw')", '2024-10-27T00:30:42Z', '2024-10-27T00:30:42', "DateTime('UTC')"])]
    #[TestWith([
        'DateTime64(9)',
        '2024-10-27T00:30:42.123456789Z',
        '2024-10-27T00:30:42.123456789',
        "DateTime64(9, 'UTC')",
    ])]
    public function test_a_date_time_key_goes_back_without_its_zone(
        string $type,
        string $value,
        string $parameter,
        string $placeholder,
    ): void {
        $columns = [['name' => 'at', 'type' => $type]];
        $transport = new ScriptedTransport()
            ->willDescribe($columns)
            ->willStream($columns, [['at' => $value], ['at' => '2030-01-01T00:00:00Z']])
            ->willStream($columns, [['at' => '2030-01-01T00:00:00Z']]);

        self::assertExtractedRowsCount(
            2,
            from_clickhouse_key_set(
                ClientMother::on($transport),
                'SELECT at FROM t',
                clickhouse_pagination_key_set(clickhouse_pagination_key_asc('at')),
            )
                ->withSchema(schema(datetime_schema('at')))
                ->withBatchSize(1),
        );
        static::assertSame(
            [
                'sql' => "SELECT * FROM (SELECT at FROM t\n) WHERE `at` > {flow_key_0:{$placeholder}} ORDER BY `at` ASC LIMIT {flow_limit:UInt64}",
                'parameters' => ['flow_limit' => 2, 'flow_key_0' => $parameter],
            ],
            $transport->queries[2],
        );
    }

    #[TestWith(['Nullable(UInt8)'])]
    #[TestWith(['LowCardinality(Nullable(String))'])]
    public function test_a_null_in_a_nullable_key_is_refused_before_the_first_page(string $type): void
    {
        $transport = new ScriptedTransport()->willDescribe([['name' => 'id', 'type' => $type]])->willStream([[
            'name' => 'one',
            'type' => 'UInt8',
        ]], [['one' => 1]]);

        try {
            self::assertExtractedRowsCount(0, from_clickhouse_key_set(
                ClientMother::on($transport),
                'SELECT id FROM t WHERE id != {no:UInt8};',
                clickhouse_pagination_key_set(clickhouse_pagination_key_asc('id')),
                ['no' => 5],
            ));
            static::fail('The null was accepted.');
        } catch (RuntimeException $e) {
            static::assertSame(
                'Pagination requires non-null keys, but a row has NULL in the key column(s) "id"; filter them out with IS NOT NULL or choose non-null keys',
                $e->getMessage(),
            );
            static::assertSame(['describe', 'stream'], $transport->calls);
            static::assertSame(
                [
                    'sql' => "SELECT 1 FROM (SELECT id FROM t WHERE id != {no:UInt8}\n) WHERE isNull(`id`) LIMIT 1",
                    'parameters' => ['no' => 5],
                ],
                $transport->queries[1],
            );
        }
    }

    public function test_a_nullable_key_without_a_null(): void
    {
        $columns = [['name' => 'id', 'type' => 'Nullable(UInt8)']];

        self::assertExtractedRowsCount(1, from_clickhouse_key_set(ClientMother::on(new ScriptedTransport()
            ->willDescribe($columns)
            ->willStream([['name' => 'one', 'type' => 'UInt8']], [])
            ->willStream($columns, [[
                'id' => 1,
            ]])), 'SELECT id FROM t', clickhouse_pagination_key_set(clickhouse_pagination_key_asc('id'))));
    }

    public function test_pages_of_a_mixed_key_set(): void
    {
        $columns = [['name' => 'a', 'type' => 'UInt8'], ['name' => 'b', 'type' => 'UInt8']];
        $transport = new ScriptedTransport()
            ->willDescribe($columns)
            ->willStream($columns, [['a' => 1, 'b' => 2], ['a' => 1, 'b' => 1]])
            ->willStream($columns, [['a' => 1, 'b' => 1]]);

        self::assertExtractedRowsCount(
            2,
            from_clickhouse_key_set(
                ClientMother::on($transport),
                'SELECT a, b FROM t',
                clickhouse_pagination_key_set(clickhouse_pagination_key_asc('a'), clickhouse_pagination_key_desc('b')),
            )->withBatchSize(1),
        );
        static::assertSame(
            [
                'sql' =>
                    "SELECT * FROM (SELECT a, b FROM t\n)"
                        . ' WHERE `a` > {flow_key_0:UInt8} OR (`a` = {flow_key_0:UInt8} AND `b` < {flow_key_1:UInt8})'
                        . ' ORDER BY `a` ASC, `b` DESC LIMIT {flow_limit:UInt64}',
                'parameters' => ['flow_limit' => 2, 'flow_key_0' => 1, 'flow_key_1' => 2],
            ],
            $transport->queries[2],
        );
    }

    public function test_pages_of_one_key(): void
    {
        $transport = new ScriptedTransport()
            ->willDescribe(self::COLUMNS)
            ->willStream(self::COLUMNS, [['id' => 6], ['id' => 7], ['id' => 8]])
            ->willStream(self::COLUMNS, [['id' => 8]]);

        self::assertExtractedRowsCount(
            3,
            from_clickhouse_key_set(
                ClientMother::on($transport),
                "SELECT id FROM t WHERE id > {min:UInt8} ;\n",
                clickhouse_pagination_key_set(clickhouse_pagination_key_asc('id')),
                ['min' => 5],
            )->withBatchSize(2),
        );
        static::assertSame([
            [
                'sql' => "SELECT * FROM (SELECT id FROM t WHERE id > {min:UInt8}\n) ORDER BY `id` ASC LIMIT {flow_limit:UInt64}",
                'parameters' => ['min' => 5, 'flow_limit' => 3],
            ],
            [
                'sql' => "SELECT * FROM (SELECT id FROM t WHERE id > {min:UInt8}\n) WHERE `id` > {flow_key_0:UInt8} ORDER BY `id` ASC LIMIT {flow_limit:UInt64}",
                'parameters' => ['min' => 5, 'flow_limit' => 3, 'flow_key_0' => 7],
            ],
        ], [$transport->queries[1], $transport->queries[2]]);
        static::assertSame(['describe', 'stream', 'stream'], $transport->calls);
    }

    public function test_a_declared_schema_still_describes_once_for_the_key_types(): void
    {
        $transport = new ScriptedTransport()->willDescribe([
            ['name' => 'id', 'type' => 'UInt8'],
            ['name' => 'payload', 'type' => 'JSON'],
        ])->willStream(self::COLUMNS, [['id' => 1, 'payload' => []]]);
        $schema = schema(int_schema('id'));
        $extractor = from_clickhouse_key_set(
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
            from_clickhouse_key_set(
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
            from_clickhouse_key_set(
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
            from_clickhouse_key_set(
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
            iterator_to_array(from_clickhouse_key_set(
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
        $extraction = from_clickhouse_key_set(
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
        $extractor = from_clickhouse_key_set(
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
