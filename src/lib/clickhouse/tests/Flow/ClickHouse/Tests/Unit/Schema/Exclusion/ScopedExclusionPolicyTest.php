<?php

declare(strict_types=1);

namespace Flow\ClickHouse\Tests\Unit\Schema\Exclusion;

use Flow\ClickHouse\Schema\Exclusion\SchemaObject;
use Flow\ClickHouse\Schema\Exclusion\SchemaObjectType;
use PHPUnit\Framework\Attributes\TestWith;
use PHPUnit\Framework\TestCase;

use function Flow\ClickHouse\DSL\clickhouse_exclude_database;
use function Flow\ClickHouse\DSL\clickhouse_exclude_exact;
use function Flow\ClickHouse\DSL\clickhouse_exclude_scoped;

final class ScopedExclusionPolicyTest extends TestCase
{
    #[TestWith([null, null, true])]
    #[TestWith([SchemaObjectType::TABLE, null, true])]
    #[TestWith([SchemaObjectType::VIEW, null, false])]
    #[TestWith([null, 'shop', true])]
    #[TestWith([null, 'stats', false])]
    #[TestWith([SchemaObjectType::TABLE, 'shop', true])]
    #[TestWith([SchemaObjectType::TABLE, 'stats', false])]
    #[TestWith([SchemaObjectType::VIEW, 'shop', false])]
    public function test_scope_of_a_table(?SchemaObjectType $type, ?string $database, bool $excluded): void
    {
        $policy = clickhouse_exclude_scoped(clickhouse_exclude_exact('orders'), $type, $database);

        static::assertSame($excluded, $policy->exclude(new SchemaObject(SchemaObjectType::TABLE, 'orders', 'shop')));
        static::assertFalse($policy->exclude(new SchemaObject(SchemaObjectType::TABLE, 'events', 'shop')));
    }

    public function test_a_database_scope_never_matches_a_function(): void
    {
        $function = new SchemaObject(SchemaObjectType::FUNCTION, 'f');
        $name = clickhouse_exclude_exact('f');

        static::assertFalse(clickhouse_exclude_scoped($name, database: 'shop')->exclude($function));
        static::assertFalse(clickhouse_exclude_database('shop')->exclude($function));
        static::assertTrue(clickhouse_exclude_scoped($name, SchemaObjectType::FUNCTION)->exclude($function));
    }

    #[TestWith([SchemaObjectType::TABLE, 'orders', 'shop', true])]
    #[TestWith([SchemaObjectType::VIEW, "a\nb", 'shop', true])]
    #[TestWith([SchemaObjectType::MATERIALIZED_VIEW, 'mv', 'shop_2', false])]
    public function test_a_whole_database(SchemaObjectType $type, string $name, string $database, bool $excluded): void
    {
        static::assertSame(
            $excluded,
            clickhouse_exclude_database('shop')->exclude(new SchemaObject($type, $name, $database)),
        );
    }
}
