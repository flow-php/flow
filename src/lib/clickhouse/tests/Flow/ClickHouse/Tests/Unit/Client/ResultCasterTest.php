<?php

declare(strict_types=1);

namespace Flow\ClickHouse\Tests\Unit\Client;

use Flow\ClickHouse\Client\ResultCaster;
use PHPUnit\Framework\Attributes\TestWith;
use PHPUnit\Framework\TestCase;

use function json_decode;
use function var_export;

use const INF;
use const NAN;
use const PHP_INT_MAX;
use const PHP_INT_MIN;

final class ResultCasterTest extends TestCase
{
    #[TestWith(['Array(Float64)'])]
    #[TestWith(['Array(Nullable(Float32))'])]
    #[TestWith(['Map(String, Float64)'])]
    #[TestWith(['Tuple(a Float64)'])]
    #[TestWith(['Tuple(Float32)'])]
    public function test_nan_inside_a_nested_type(string $type): void
    {
        static::assertSame(
            var_export(['v' => [NAN]], true),
            var_export(new ResultCaster([['name' => 'v', 'type' => $type]])->cast(['v' => ['nan']]), true),
        );
    }

    #[TestWith(['Float32'])]
    #[TestWith(['Float64'])]
    #[TestWith(['Nullable(Float64)'])]
    #[TestWith(['LowCardinality(Nullable(Float32))'])]
    public function test_nan_is_a_float(string $type): void
    {
        static::assertNan(new ResultCaster([['name' => 'v', 'type' => $type]])->cast(['v' => 'nan'])['v']);
    }

    #[TestWith(['Int64'])]
    #[TestWith(['Nullable(Int64)'])]
    #[TestWith(['Nullable(Float64)'])]
    #[TestWith(['LowCardinality(Nullable(Int64))'])]
    #[TestWith(['Array(Int64)'])]
    #[TestWith(['Map(String, Int64)'])]
    #[TestWith(['Tuple(a Int64)'])]
    #[TestWith(['Nullable(String)'])]
    #[TestWith(['Nullable(Nothing)'])]
    public function test_null_stays_null(string $type): void
    {
        static::assertSame(['v' => null], new ResultCaster([['name' => 'v', 'type' => $type]])->cast(['v' => null]));
    }

    #[TestWith(['Int8', -5, -5])]
    #[TestWith(['UInt32', 4_294_967_295, 4_294_967_295])]
    #[TestWith(['Int64', '9223372036854775807', PHP_INT_MAX])]
    #[TestWith(['Int64', '-9223372036854775808', PHP_INT_MIN])]
    #[TestWith(['Nullable(Int64)', '5', 5])]
    #[TestWith(['LowCardinality(Int64)', '5', 5])]
    #[TestWith(['UInt64', '18446744073709551615', '18446744073709551615'])]
    #[TestWith(['Int128', '5', '5'])]
    #[TestWith(['Int256', '5', '5'])]
    #[TestWith(['UInt128', '5', '5'])]
    #[TestWith(['UInt256', '5', '5'])]
    #[TestWith(['Decimal(18, 2)', '1.5', '1.5'])]
    #[TestWith(['Float64', 1.5, 1.5])]
    #[TestWith(['Float64', 5, 5.0])]
    #[TestWith(['Float32', 5, 5.0])]
    #[TestWith(['Float64', 'inf', INF])]
    #[TestWith(['Float32', '-inf', -INF])]
    #[TestWith(['Bool', true, true])]
    #[TestWith(['String', '5', '5'])]
    #[TestWith(['String', 'nan', 'nan'])]
    #[TestWith(['FixedString(3)', "a\0\0", "a\0\0"])]
    #[TestWith(['LowCardinality(Nullable(String))', 'inf', 'inf'])]
    #[TestWith(["Enum8('Int64' = 1, 'b, c)' = 2)", 'Int64', 'Int64'])]
    #[TestWith(['IPv4', '127.0.0.1', '127.0.0.1'])]
    #[TestWith(['UUID', '61f0c404-5cb3-11e7-907b-a6006ad3dba0', '61f0c404-5cb3-11e7-907b-a6006ad3dba0'])]
    #[TestWith(['Date', '2026-01-02', '2026-01-02'])]
    #[TestWith(["DateTime64(3, 'UTC')", '2026-01-02T03:04:05.678Z', '2026-01-02T03:04:05.678Z'])]
    #[TestWith(['Array(Int64)', ['1', '2'], [1, 2]])]
    #[TestWith(['Array(Nullable(Int64))', ['1', null], [1, null]])]
    #[TestWith(['Array(Array(Int64))', [['1'], []], [[1], []]])]
    #[TestWith(['Array(UInt64)', ['1'], ['1']])]
    #[TestWith(['Array(Float64)', [1, 'inf', '-inf'], [1.0, INF, -INF]])]
    #[TestWith(['Map(String, Int64)', ['a' => '1', 'b' => '2'], ['a' => 1, 'b' => 2]])]
    #[TestWith(['Map(String, Array(Nullable(Int64)))', ['a' => ['1', null]], ['a' => [1, null]]])]
    #[TestWith(['Tuple(a Int64, b Float64)', ['a' => '1', 'b' => 2], ['a' => 1, 'b' => 2.0]])]
    #[TestWith(['Tuple(Int64, String, Float64)', ['1', '1', 2], [1, '1', 2.0]])]
    #[TestWith(['Tuple(a String, b Nullable(Int64))', ['a' => '1', 'b' => null], ['a' => '1', 'b' => null]])]
    #[TestWith(['Tuple(`a, (\\` b` Int64, `1` Int64)', ['a, (` b' => '1', 1 => '2'], ['a, (` b' => 1, 1 => 2]])]
    #[TestWith([
        'Array(Tuple(a UInt64, b Nullable(Float32)))',
        [['a' => '1', 'b' => 2], ['a' => '3', 'b' => null], ['a' => '4', 'b' => 'inf']],
        [['a' => '1', 'b' => 2.0], ['a' => '3', 'b' => null], ['a' => '4', 'b' => INF]],
    ])]
    #[TestWith(['SimpleAggregateFunction(sum, Int64)', '5', 5])]
    #[TestWith(['SimpleAggregateFunction(max, Nullable(Float64))', null, null])]
    #[TestWith(['SimpleAggregateFunction(groupArrayArray(3), Array(Int64))', ['1'], [1]])]
    #[TestWith(['SimpleAggregateFunction(anyLast, String)', '5', '5'])]
    #[TestWith(['Nested(x Int64, y String)', [['x' => '1', 'y' => '2']], [['x' => 1, 'y' => '2']]])]
    #[TestWith(['Nested(x String)', [['x' => '1']], [['x' => '1']]])]
    public function test_value_contract(string $type, mixed $value, mixed $expected): void
    {
        static::assertSame(
            ['v' => $expected],
            new ResultCaster([['name' => 'v', 'type' => $type]])->cast(['v' => $value]),
        );
    }

    #[TestWith(['Map(UInt8, String)', '{"1":"x"}', [1 => 'x']])]
    #[TestWith(['Map(Int64, String)', '{"-5":"x","9223372036854775807":"y"}', [-5 => 'x', PHP_INT_MAX => 'y']])]
    #[TestWith(['Map(Int64, Int64)', '{"-9223372036854775808":"1"}', ['-9223372036854775808' => 1]])]
    #[TestWith(['Map(UInt64, Int64)', '{"1":"1","18446744073709551615":"2"}', [1 => 1, '18446744073709551615' => 2]])]
    #[TestWith(['Map(String, String)', '{"1":"x","01":"y"}', [1 => 'x', '01' => 'y']])]
    public function test_map_keys_are_php_array_keys(string $type, string $json, array $expected): void
    {
        static::assertSame(
            ['v' => $expected],
            new ResultCaster([['name' => 'v', 'type' => $type]])->cast(['v' => json_decode($json, true)]),
        );
    }

    public function test_only_columns_that_need_a_change_are_changed(): void
    {
        static::assertSame(
            ['id' => '5', 'count' => 5, 1 => 1.0, 'note' => '5'],
            new ResultCaster([
                ['name' => 'id', 'type' => 'UInt64'],
                ['name' => 'count', 'type' => 'Int64'],
                ['name' => '1', 'type' => 'Float64'],
                ['name' => 'note', 'type' => 'String'],
            ])->cast(['id' => '5', 'count' => '5', 1 => 1, 'note' => '5']),
        );
    }

    public function test_string_columns_are_returned_without_a_walk(): void
    {
        $columns = [['name' => 'a', 'type' => 'String'], ['name' => 'b', 'type' => 'Array(LowCardinality(String))']];

        static::assertSame([], new ResultCaster($columns)->cast([]));
        static::assertSame(['a' => '1', 'b' => ['2']], new ResultCaster($columns)->cast(['a' => '1', 'b' => ['2']]));
    }
}
