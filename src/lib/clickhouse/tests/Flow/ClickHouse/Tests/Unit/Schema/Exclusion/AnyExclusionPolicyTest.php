<?php

declare(strict_types=1);

namespace Flow\ClickHouse\Tests\Unit\Schema\Exclusion;

use Flow\ClickHouse\Schema\Exclusion\SchemaObject;
use Flow\ClickHouse\Schema\Exclusion\SchemaObjectType;
use PHPUnit\Framework\TestCase;

use function Flow\ClickHouse\DSL\clickhouse_exclude_any;
use function Flow\ClickHouse\DSL\clickhouse_exclude_exact;
use function Flow\ClickHouse\DSL\clickhouse_exclude_starts_with;

final class AnyExclusionPolicyTest extends TestCase
{
    public function test_one_policy_is_enough(): void
    {
        $policy = clickhouse_exclude_any(clickhouse_exclude_exact('orders'), clickhouse_exclude_starts_with('tmp_'));

        static::assertTrue($policy->exclude(new SchemaObject(SchemaObjectType::TABLE, 'orders', 'shop')));
        static::assertTrue($policy->exclude(new SchemaObject(SchemaObjectType::TABLE, 'tmp_1', 'shop')));
        static::assertFalse($policy->exclude(new SchemaObject(SchemaObjectType::TABLE, 'events', 'shop')));
    }

    public function test_no_policy_excludes_nothing(): void
    {
        static::assertFalse(clickhouse_exclude_any()->exclude(new SchemaObject(SchemaObjectType::VIEW, 'v', 'shop')));
    }
}
