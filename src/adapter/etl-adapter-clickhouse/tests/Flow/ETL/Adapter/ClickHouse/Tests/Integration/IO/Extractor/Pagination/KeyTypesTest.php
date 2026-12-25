<?php

declare(strict_types=1);

namespace Flow\ETL\Adapter\ClickHouse\Tests\Integration\IO\Extractor\Pagination;

use Flow\ClickHouse\Tests\Context\TransportsContext;
use Flow\ETL\Adapter\ClickHouse\IO\Extractor\Pagination\Key;
use Flow\ETL\Adapter\ClickHouse\IO\Extractor\Pagination\Order;
use Flow\ETL\Adapter\ClickHouse\Tests\Integration\ClickHouseTestCase;
use Generator;
use PHPUnit\Framework\Attributes\DataProvider;

use function array_column;
use function array_map;
use function array_unique;
use function Flow\ETL\Adapter\ClickHouse\clickhouse_pagination_key_set;
use function Flow\ETL\Adapter\ClickHouse\from_clickhouse_key_set;
use function Flow\ETL\Adapter\ClickHouse\from_clickhouse_limit_offset;
use function Flow\ETL\Adapter\ClickHouse\from_clickhouse_stream;
use function Flow\ETL\DSL\df;
use function Flow\ETL\DSL\schema;
use function Flow\ETL\DSL\string_schema;
use function implode;
use function in_array;
use function range;
use function sprintf;
use function str_replace;

final class KeyTypesTest extends ClickHouseTestCase
{
    /**
     * @return Generator<string, list<mixed>>
     */
    public static function key_types(): Generator
    {
        // the names of an enum sort against its numbers, so a comparison of the texts loses rows
        $values = implode(', ', array_map(
            static fn(int $id): string => sprintf("'v%d' = %d", 99 - $id, $id),
            range(0, 59),
        ));

        foreach ([
            'Bool' => 'number > 0',
            'Date' => "toDate('2024-01-01') + number",
            'Date32' => "toDate32('1900-01-01') + number",
            'DateTime' => "toDateTime('2024-10-27 00:00:00', 'UTC') + number * 60",
            "DateTime('Europe/Warsaw')" => "toDateTime('2024-10-27 00:30:00', 'UTC') + number * 60",
            'DateTime64(9)' => "toDateTime64('2024-10-27 00:00:00.123456789', 9, 'UTC') + toIntervalNanosecond(number)",
            'Decimal(18, 4)' => 'number / 8',
            "Enum8({$values})" => 'toInt8(number)',
            "Enum16({$values})" => 'toInt16(number)',
            'FixedString(4)' => 'toString(number)',
            'IPv4' => 'toIPv4(number * 20000000)',
            'IPv6' => "concat(hex(number), '::1')",
            'Int8' => 'number - 30',
            'Int16' => 'number - 30',
            'Int32' => 'number - 30',
            'Int64' => 'number - 30',
            'Int128' => 'number - 30',
            'Int256' => 'number - 30',
            'String' => 'toString(number)',
            'Time' => 'toTime(number * 1000)',
            'Time64(9)' => 'toTime64(number + 0.123456789, 9)',
            'UInt8' => 'number',
            'UInt16' => 'number',
            'UInt32' => 'number',
            'UInt64' => '18446744073709551615 - number',
            'UInt128' => 'number',
            'UInt256' => 'number',
            'UUID' => "concat('00000000-0000-0000-0000-0000000000', leftPad(hex(number), 2, '0'))",
            'LowCardinality(String)' => 'toString(number)',
            'LowCardinality(Nullable(String))' => 'toString(number)',
            'Nullable(DateTime)' => "toDateTime('2024-10-27 00:00:00', 'UTC') + number",
            'Nullable(UInt8)' => 'number',
        ] as $type => $expression) {
            foreach (Order::cases() as $order) {
                $cases = ["{$type} {$order->value}" => [$type, $expression, $type === 'Bool' ? 2 : 60, $order]];

                yield from in_array($type, ['Int256', 'UInt256'], true)
                    ? TransportsContext::withCases([], $cases)
                    : TransportsContext::withCases($cases);
            }
        }
    }

    #[DataProvider('key_types')]
    public function test_each_row_comes_once_in_order(
        string $transport,
        string $type,
        string $expression,
        int $rows,
        Order $order,
    ): void {
        $this->client = $this->client($transport);
        $query = sprintf(
            "SELECT CAST(%s, '%s') AS key FROM numbers(%d)",
            $expression,
            str_replace("'", "\\'", $type),
            $rows,
        );
        // the text of the server, because a Flow value of DateTime64(9) has no nanoseconds
        $schema = schema(string_schema('key'));
        $keySet = clickhouse_pagination_key_set(new Key('key', $order));
        $expected = array_column(
            df()
                ->read(from_clickhouse_stream(
                    $this->client,
                    "SELECT * FROM ({$query}) ORDER BY key {$order->value}",
                )->withSchema($schema))
                ->fetch()
                ->toArray(),
            'key',
        );

        static::assertCount($rows, array_unique($expected));
        static::assertSame($expected, array_column(
            df()
                ->read(from_clickhouse_key_set($this->client, $query, $keySet)->withSchema($schema)->withBatchSize(7))
                ->fetch()
                ->toArray(),
            'key',
        ));
        static::assertSame($expected, array_column(
            df()
                ->read(
                    from_clickhouse_limit_offset($this->client, $query, $keySet)->withSchema($schema)->withBatchSize(7),
                )
                ->fetch()
                ->toArray(),
            'key',
        ));
    }
}
