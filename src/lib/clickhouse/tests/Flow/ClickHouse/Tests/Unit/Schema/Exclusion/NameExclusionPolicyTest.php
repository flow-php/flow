<?php

declare(strict_types=1);

namespace Flow\ClickHouse\Tests\Unit\Schema\Exclusion;

use Flow\ClickHouse\Schema\Exclusion\ExclusionPolicy;
use Flow\ClickHouse\Schema\Exclusion\NameExclusionPolicy;
use Flow\ClickHouse\Schema\Exclusion\SchemaObject;
use Flow\ClickHouse\Schema\Exclusion\SchemaObjectType;
use Generator;
use InvalidArgumentException;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;

use function Flow\ClickHouse\DSL\clickhouse_exclude_ends_with;
use function Flow\ClickHouse\DSL\clickhouse_exclude_exact;
use function Flow\ClickHouse\DSL\clickhouse_exclude_pattern;
use function Flow\ClickHouse\DSL\clickhouse_exclude_starts_with;

final class NameExclusionPolicyTest extends TestCase
{
    /**
     * @return Generator<string, array{ExclusionPolicy, string, bool}>
     */
    public static function names(): Generator
    {
        yield 'any' => [NameExclusionPolicy::any(), 'orders', true];
        yield 'any, a line break' => [NameExclusionPolicy::any(), "\n", true];
        yield 'exact' => [clickhouse_exclude_exact('orders'), 'orders', true];
        yield 'exact, longer at the end' => [clickhouse_exclude_exact('orders'), 'orders_2', false];
        yield 'exact, longer at the start' => [clickhouse_exclude_exact('orders'), 'my_orders', false];
        yield 'exact, another case' => [clickhouse_exclude_exact('orders'), 'Orders', false];
        yield 'exact, a line break at the end' => [clickhouse_exclude_exact('orders'), "orders\n", false];
        yield 'exact with regex characters' => [clickhouse_exclude_exact('a.b+/#'), 'a.b+/#', true];
        yield 'exact, a dot is only a dot' => [clickhouse_exclude_exact('a.b+'), 'axbb', false];
        yield 'prefix' => [clickhouse_exclude_starts_with('tmp_'), 'tmp_orders', true];
        yield 'prefix, only inside' => [clickhouse_exclude_starts_with('tmp_'), 'a_tmp_orders', false];
        yield 'prefix, after a line break' => [clickhouse_exclude_starts_with('tmp_'), "a\ntmp_orders", false];
        yield 'prefix with regex characters' => [clickhouse_exclude_starts_with('a.b+/'), 'a.b+/c', true];
        yield 'prefix, a dot is only a dot' => [clickhouse_exclude_starts_with('a.b+'), 'axbbc', false];
        yield 'suffix' => [clickhouse_exclude_ends_with('_old'), 'orders_old', true];
        yield 'suffix, only inside' => [clickhouse_exclude_ends_with('_old'), 'orders_old_2', false];
        yield 'suffix, a line break at the end' => [clickhouse_exclude_ends_with('_old'), "orders_old\n", false];
        yield 'suffix with regex characters' => [clickhouse_exclude_ends_with('/.b+'), 'a/.b+', true];
        yield 'suffix, a dot is only a dot' => [clickhouse_exclude_ends_with('.b+'), 'axbb', false];
        yield 'pattern' => [clickhouse_exclude_pattern('/^cache_\d+$/i'), 'CACHE_12', true];
        yield 'pattern without a match' => [clickhouse_exclude_pattern('/^cache_\d+$/'), 'cache_x', false];
    }

    #[DataProvider('names')]
    public function test_names(ExclusionPolicy $policy, string $name, bool $excluded): void
    {
        static::assertSame($excluded, $policy->exclude(new SchemaObject(SchemaObjectType::TABLE, $name, 'shop')));
        static::assertSame($excluded, $policy->exclude(new SchemaObject(SchemaObjectType::FUNCTION, $name)));
    }

    public function test_a_suffix_is_only_the_end_of_the_name(): void
    {
        $policy = clickhouse_exclude_ends_with('.old');

        static::assertTrue($policy->exclude(new SchemaObject(SchemaObjectType::TABLE, 'orders.old', 'shop')));
        static::assertFalse($policy->exclude(new SchemaObject(SchemaObjectType::TABLE, 'orders_old', 'shop')));
        static::assertFalse($policy->exclude(new SchemaObject(SchemaObjectType::TABLE, 'orders.old.2', 'shop')));
    }

    public function test_a_broken_pattern(): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessageIs(
            '"cache_(" is not a regular expression. Use a pattern with delimiters, for example "/^cache_/".',
        );

        clickhouse_exclude_pattern('cache_(');
    }
}
