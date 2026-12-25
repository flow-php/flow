<?php

declare(strict_types=1);

namespace Flow\ETL\Adapter\ClickHouse\Tests\Unit\IO\Extractor\Pagination;

use Flow\ETL\Adapter\ClickHouse\IO\Extractor\Pagination\KeySet;
use Flow\ETL\Foundation\Exception\InvalidArgumentException;
use Flow\ETL\Tests\FlowTestCase;
use Generator;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\Attributes\TestWith;

use function Flow\ETL\Adapter\ClickHouse\clickhouse_pagination_key_asc;
use function Flow\ETL\Adapter\ClickHouse\clickhouse_pagination_key_desc;
use function Flow\ETL\Adapter\ClickHouse\clickhouse_pagination_key_set;

final class KeySetTest extends FlowTestCase
{
    /**
     * @return Generator<string, array{KeySet, string, string}>
     */
    public static function key_sets(): Generator
    {
        yield 'one' => [
            clickhouse_pagination_key_set(clickhouse_pagination_key_asc('a')),
            '`a` ASC',
            '`a` > {flow_key_0:A}',
        ];
        yield 'one descending' => [
            clickhouse_pagination_key_set(clickhouse_pagination_key_desc('a')),
            '`a` DESC',
            '`a` < {flow_key_0:A}',
        ];
        yield 'two' => [
            clickhouse_pagination_key_set(clickhouse_pagination_key_asc('a'), clickhouse_pagination_key_asc('b')),
            '`a` ASC, `b` ASC',
            '`a` > {flow_key_0:A} OR (`a` = {flow_key_0:A} AND `b` > {flow_key_1:B})',
        ];
        yield 'two mixed' => [
            clickhouse_pagination_key_set(clickhouse_pagination_key_asc('a'), clickhouse_pagination_key_desc('b')),
            '`a` ASC, `b` DESC',
            '`a` > {flow_key_0:A} OR (`a` = {flow_key_0:A} AND `b` < {flow_key_1:B})',
        ];
        yield 'three' => [
            clickhouse_pagination_key_set(
                clickhouse_pagination_key_asc('a'),
                clickhouse_pagination_key_asc('b'),
                clickhouse_pagination_key_asc('c'),
            ),
            '`a` ASC, `b` ASC, `c` ASC',
            '`a` > {flow_key_0:A} OR (`a` = {flow_key_0:A} AND `b` > {flow_key_1:B})'
                . ' OR (`a` = {flow_key_0:A} AND `b` = {flow_key_1:B} AND `c` > {flow_key_2:C})',
        ];
    }

    #[TestWith(['Int8', 'Int8'])]
    #[TestWith(['UInt256', 'UInt256'])]
    #[TestWith(['Decimal(18, 4)', 'Decimal(18, 4)'])]
    #[TestWith(['Date', 'Date'])]
    #[TestWith(['Date32', 'Date32'])]
    #[TestWith(['Time', 'Time'])]
    #[TestWith(['Time64(9)', 'Time64(9)'])]
    #[TestWith(['Bool', 'Bool'])]
    #[TestWith(['IPv4', 'IPv4'])]
    #[TestWith(['IPv6', 'IPv6'])]
    #[TestWith(['FixedString(4)', 'FixedString(4)'])]
    #[TestWith(['LowCardinality(FixedString(4))', 'LowCardinality(FixedString(4))'])]
    #[TestWith(['UUID', 'UUID'])]
    #[TestWith(["Enum8('a' = 1, 'b, c)' = 2)", "Enum8('a' = 1, 'b, c)' = 2)"])]
    #[TestWith(['LowCardinality(String)', 'LowCardinality(String)'])]
    #[TestWith(['Nullable(String)', 'Nullable(String)'])]
    #[TestWith(['DateTime', "DateTime('UTC')"])]
    #[TestWith(["DateTime('Europe/Warsaw')", "DateTime('UTC')"])]
    #[TestWith(['Nullable(DateTime)', "DateTime('UTC')"])]
    #[TestWith(['DateTime64(9)', "DateTime64(9, 'UTC')"])]
    #[TestWith(["DateTime64(3, 'Europe/Warsaw')", "DateTime64(3, 'UTC')"])]
    public function test_a_placeholder_type(string $type, string $placeholder): void
    {
        static::assertSame(
            [$placeholder],
            clickhouse_pagination_key_set(clickhouse_pagination_key_asc('id'))->placeholderTypes([
                ['name' => 'other', 'type' => 'Array(String)'],
                ['name' => 'id', 'type' => $type],
            ]),
        );
    }

    #[TestWith([
        'price',
        'String',
        'Pagination key "price" is not a column of the query. The query returns: id, name.',
    ])]
    #[TestWith([
        'id',
        'Float64',
        'Pagination key "id" has ClickHouse type "Float64". NaN has no place in a comparison, so rows could be lost. Choose another key.',
    ])]
    #[TestWith([
        'id',
        'Nullable(Float32)',
        'Pagination key "id" has ClickHouse type "Nullable(Float32)". NaN has no place in a comparison, so rows could be lost. Choose another key.',
    ])]
    #[TestWith([
        'id',
        'BFloat16',
        'Pagination key "id" has ClickHouse type "BFloat16". NaN has no place in a comparison, so rows could be lost. Choose another key.',
    ])]
    #[TestWith([
        'id',
        'Array(String)',
        'Pagination key "id" has ClickHouse type "Array(String)", and Flow cannot page by it. Choose another key.',
    ])]
    #[TestWith([
        'id',
        'Tuple(a UInt8)',
        'Pagination key "id" has ClickHouse type "Tuple(a UInt8)", and Flow cannot page by it. Choose another key.',
    ])]
    public function test_a_refused_key(string $key, string $type, string $message): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessageIs($message);

        clickhouse_pagination_key_set(clickhouse_pagination_key_asc($key))->placeholderTypes([
            ['name' => 'id', 'type' => $type],
            ['name' => 'name', 'type' => 'String'],
        ]);
    }

    public function test_a_reserved_parameter_name(): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessageIs(
            'The parameter name "flow_limit" is reserved for pages. Rename the parameter, names must not start with "flow_".',
        );

        clickhouse_pagination_key_set(clickhouse_pagination_key_asc('id'))->refuseReservedNames([
            'min' => 1,
            'flow_limit' => 5,
        ]);
    }

    #[DataProvider('key_sets')]
    public function test_order_by_and_condition(KeySet $keySet, string $orderBy, string $condition): void
    {
        static::assertSame($orderBy, $keySet->orderBy());
        static::assertSame($condition, $keySet->condition(['A', 'B', 'C']));
    }

    public function test_names_are_quoted(): void
    {
        $keySet = clickhouse_pagination_key_set(clickhouse_pagination_key_asc('a`b'));

        static::assertSame('`a\\`b` ASC', $keySet->orderBy());
        static::assertSame('`a\\`b` > {flow_key_0:String}', $keySet->condition(['String']));
        static::assertSame('isNull(`a\\`b`)', $keySet->nullCondition([[
            'name' => 'a`b',
            'type' => 'Nullable(String)',
        ]]));
    }

    public function test_no_key(): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessageIs('KeySet requires at least one key');

        clickhouse_pagination_key_set();
    }

    public function test_null_condition_has_only_the_nullable_keys(): void
    {
        $keySet = clickhouse_pagination_key_set(
            clickhouse_pagination_key_asc('a'),
            clickhouse_pagination_key_asc('b'),
            clickhouse_pagination_key_asc('c'),
        );

        static::assertSame('isNull(`a`) OR isNull(`c`)', $keySet->nullCondition([
            ['name' => 'a', 'type' => 'Nullable(String)'],
            ['name' => 'b', 'type' => 'String'],
            ['name' => 'c', 'type' => 'LowCardinality(Nullable(String))'],
            ['name' => 'd', 'type' => 'Nullable(String)'],
        ]));
        static::assertNull($keySet->nullCondition([
            ['name' => 'a', 'type' => 'String'],
            ['name' => 'b', 'type' => 'String'],
            ['name' => 'c', 'type' => 'LowCardinality(String)'],
            ['name' => 'd', 'type' => 'Nullable(String)'],
        ]));
    }

    public function test_parameters_of_a_cursor(): void
    {
        static::assertSame(
            ['flow_key_0' => '2024-10-27T00:30:42.123456789', 'flow_key_1' => 'Z', 'flow_key_2' => 7],
            clickhouse_pagination_key_set(
                clickhouse_pagination_key_asc('at'),
                clickhouse_pagination_key_asc('name'),
                clickhouse_pagination_key_asc('id'),
            )->parameters(['at' => '2024-10-27T00:30:42.123456789Z', 'name' => 'Z', 'id' => 7], [
                "DateTime64(9, 'UTC')",
                'String',
                'UInt8',
            ]),
        );
    }
}
