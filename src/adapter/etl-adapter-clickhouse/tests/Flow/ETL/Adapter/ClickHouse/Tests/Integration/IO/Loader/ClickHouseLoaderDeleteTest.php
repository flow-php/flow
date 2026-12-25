<?php

declare(strict_types=1);

namespace Flow\ETL\Adapter\ClickHouse\Tests\Integration\IO\Loader;

use Flow\ClickHouse\Tests\Context\TransportsContext;
use Flow\ETL\Adapter\ClickHouse\IO\Loader\Operation;
use Flow\ETL\Adapter\ClickHouse\Tests\Integration\ClickHouseTestCase;
use Generator;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\Attributes\DataProviderExternal;

use function array_map;
use function array_values;
use function Flow\ETL\Adapter\ClickHouse\clickhouse_delete_options;
use function Flow\ETL\Adapter\ClickHouse\to_clickhouse_table;
use function Flow\ETL\DSL\df;
use function Flow\ETL\DSL\from_array;
use function Flow\ETL\DSL\int_schema;
use function Flow\ETL\DSL\schema;
use function Flow\ETL\DSL\string_schema;

final class ClickHouseLoaderDeleteTest extends ClickHouseTestCase
{
    /**
     * @return Generator<string, list<mixed>>
     */
    public static function keys(): Generator
    {
        yield from TransportsContext::withCases([
            [['id'], [[3, 'PL'], [3, "it's"]]],
            [['id', 'country'], [[1, 'PL'], [2, 'DE'], [3, 'PL'], [3, "it's"]]],
            [['country'], [[3, "it's"]]],
        ]);
    }

    #[DataProviderExternal(TransportsContext::class, 'transports')]
    public function test_a_key_with_a_number_as_its_name(string $transport): void
    {
        $this->client = $this->client($transport);
        $this->createTable('delete_number_name', '`1` UInt32');
        $this->client->execute('INSERT INTO delete_number_name VALUES (7), (8)');

        df()
            ->read(from_array([['1' => 7]], schema(int_schema('1'))))
            ->write(
                to_clickhouse_table($this->client, 'delete_number_name')
                    ->withOperation(Operation::DELETE)
                    ->withDeleteOptions(clickhouse_delete_options(['1'])),
            )
            ->run();

        static::assertSame([['1' => 8]], $this->client->fetchAll('SELECT * FROM delete_number_name'));
    }

    /**
     * @param non-empty-list<string> $keys
     * @param list<array{int, string}> $rows
     */
    #[DataProvider('keys')]
    public function test_delete(string $transport, array $keys, array $rows): void
    {
        $this->client = $this->client($transport);
        $this->createTable('delete_rows', 'id UInt32, country String');
        $this->client->execute(
            "INSERT INTO delete_rows VALUES (1, 'PL'), (1, 'DE'), (2, 'PL'), (2, 'DE'), (3, 'PL'), (3, 'it\\'s')",
        );

        df()
            ->read(from_array(
                [
                    ['country' => 'DE', 'id' => 1, 'not_in_table' => 1],
                    ['country' => 'PL', 'id' => 2, 'not_in_table' => 1],
                    ['country' => 'no row', 'id' => 9, 'not_in_table' => 1],
                ],
                schema(string_schema('country'), int_schema('id'), int_schema('not_in_table')),
            ))
            ->write(
                to_clickhouse_table($this->client, 'delete_rows')
                    ->withOperation(Operation::DELETE)
                    ->withDeleteOptions(clickhouse_delete_options($keys)),
            )
            ->run();

        static::assertSame($rows, array_map(
            array_values(...),
            $this->client->fetchAll("SELECT * FROM delete_rows ORDER BY id, country = 'it\\'s', country = 'DE'"),
        ));
    }
}
