<?php

declare(strict_types=1);

namespace Flow\ETL\Adapter\ClickHouse\Tests\Integration\IO\Extractor\Pagination;

use Flow\ClickHouse\Tests\Context\TransportsContext;
use Flow\ETL\Adapter\ClickHouse\Tests\Integration\ClickHouseTestCase;
use Flow\ETL\Foundation\Exception\RuntimeException;
use Generator;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\Attributes\DataProviderExternal;

use function array_column;
use function array_map;
use function bin2hex;
use function Flow\ETL\Adapter\ClickHouse\clickhouse_pagination_key_asc;
use function Flow\ETL\Adapter\ClickHouse\clickhouse_pagination_key_desc;
use function Flow\ETL\Adapter\ClickHouse\clickhouse_pagination_key_set;
use function Flow\ETL\Adapter\ClickHouse\from_clickhouse_key_set;
use function Flow\ETL\DSL\df;
use function random_bytes;
use function range;

final class KeySetPaginationTest extends ClickHouseTestCase
{
    /**
     * @return Generator<string, list<mixed>>
     */
    public static function queries(): Generator
    {
        yield from TransportsContext::withCases([
            ['SELECT id FROM extractor_key_set WHERE id > {min:UInt32} OR id = 1'],
            ['SELECT id FROM extractor_key_set WHERE id > {min:UInt32} OR id = 1 -- the last comment'],
            ["SELECT id FROM extractor_key_set WHERE id > {min:UInt32} OR id = 1;\n"],
            ['SELECT id FROM extractor_key_set WHERE id > {min:UInt32} OR id = 1; -- end'],
        ]);
    }

    protected function setUp(): void
    {
        parent::setUp();

        $this->createTable('extractor_key_set', 'id UInt32, team UInt8, name Nullable(String)');
        $this->client->insert(
            'extractor_key_set',
            ['id', 'team', 'name'],
            array_map(static fn(int $id): array => [$id, $id % 3, $id === 13 ? null : "user {$id}"], range(25, 1)),
        );
    }

    #[DataProviderExternal(TransportsContext::class, 'transports')]
    public function test_a_map_with_text_keys_that_are_whole_numbers(string $transport): void
    {
        $this->client = $this->client($transport);

        static::assertSame(
            array_map(static fn(int $id): array => ['id' => $id, 'counts' => [$id => 1, -1 => 2]], range(1, 25)),
            df()
                ->read(from_clickhouse_key_set(
                    $this->client,
                    "SELECT id, map(toString(id), 1, '-1', 2) AS counts FROM extractor_key_set",
                    clickhouse_pagination_key_set(clickhouse_pagination_key_asc('id')),
                ))
                ->fetch()
                ->toArray(),
        );
    }

    #[DataProviderExternal(TransportsContext::class, 'transports')]
    public function test_a_read_of_five_pages_describes_the_query_one_time(string $transport): void
    {
        $column = 'described_' . bin2hex(random_bytes(4));

        static::assertSame(
            10,
            df()
                ->read(from_clickhouse_key_set(
                    $this->client($transport),
                    "SELECT number AS id, toString(number) AS {$column} FROM numbers(10)",
                    clickhouse_pagination_key_set(clickhouse_pagination_key_asc('id')),
                )->withBatchSize(2))
                ->count(),
        );

        $this->client->execute('SYSTEM FLUSH LOGS');

        static::assertSame(1, $this->client->fetchScalarInt(
            "SELECT count() FROM system.query_log WHERE type = 'QueryFinish' AND query_kind = 'Describe' AND position(query, {column:String}) > 0 AND position(query, 'EXPLAIN ESTIMATE') = 0",
            ['column' => $column],
        ));
    }

    #[DataProviderExternal(TransportsContext::class, 'transports')]
    public function test_a_null_in_a_key(string $transport): void
    {
        $this->client = $this->client($transport);
        $this->expectException(RuntimeException::class);
        $this->expectExceptionMessageIs(
            'Pagination requires non-null keys, but a row has NULL in the key column(s) "name"; filter them out with IS NOT NULL or choose non-null keys',
        );

        df()->read(from_clickhouse_key_set(
            $this->client,
            'SELECT * FROM extractor_key_set',
            clickhouse_pagination_key_set(clickhouse_pagination_key_asc('name')),
        )->withBatchSize(7))->run();
    }

    #[DataProviderExternal(TransportsContext::class, 'transports')]
    public function test_a_tie(string $transport): void
    {
        $this->client = $this->client($transport);
        $this->expectException(RuntimeException::class);
        $this->expectExceptionMessageIs(
            'Pagination requires unique keys, but two rows share the key (team = 0); add a unique column (for example the primary key) to the keys as the least significant key',
        );

        df()->read(from_clickhouse_key_set(
            $this->client,
            'SELECT * FROM extractor_key_set',
            clickhouse_pagination_key_set(clickhouse_pagination_key_asc('team')),
        )->withBatchSize(7))->run();
    }

    #[DataProviderExternal(TransportsContext::class, 'transports')]
    public function test_each_row_comes_once(string $transport): void
    {
        $this->client = $this->client($transport);
        $rows = df()
            ->read(from_clickhouse_key_set(
                $this->client,
                'SELECT * FROM extractor_key_set',
                clickhouse_pagination_key_set(clickhouse_pagination_key_asc('id')),
            )->withBatchSize(7))
            ->fetch()
            ->toArray();

        static::assertSame(range(1, 25), array_column($rows, 'id'));
        static::assertSame(['id' => 25, 'team' => 1, 'name' => 'user 25'], $rows[24]);
    }

    #[DataProviderExternal(TransportsContext::class, 'transports')]
    public function test_keys_in_mixed_directions(string $transport): void
    {
        $this->client = $this->client($transport);
        static::assertSame(
            [...range(24, 3, -3), ...range(25, 1, -3), ...range(23, 2, -3)],
            array_column(
                df()
                    ->read(from_clickhouse_key_set(
                        $this->client,
                        'SELECT * FROM extractor_key_set',
                        clickhouse_pagination_key_set(
                            clickhouse_pagination_key_asc('team'),
                            clickhouse_pagination_key_desc('id'),
                        ),
                    )->withBatchSize(7))
                    ->fetch()
                    ->toArray(),
                'id',
            ),
        );
    }

    #[DataProvider('queries')]
    public function test_the_condition_and_the_parameter_of_the_developer(string $transport, string $query): void
    {
        $this->client = $this->client($transport);

        static::assertSame(
            [1, ...range(11, 25)],
            array_column(
                df()
                    ->read(from_clickhouse_key_set(
                        $this->client,
                        $query,
                        clickhouse_pagination_key_set(clickhouse_pagination_key_asc('id')),
                        ['min' => 10],
                    )->withBatchSize(7))
                    ->fetch()
                    ->toArray(),
                'id',
            ),
        );
    }
}
