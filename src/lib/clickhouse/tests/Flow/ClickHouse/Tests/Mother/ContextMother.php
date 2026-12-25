<?php

declare(strict_types=1);

namespace Flow\ClickHouse\Tests\Mother;

use Flow\ClickHouse\Client\RowMapper\Context;
use Flow\ClickHouse\Schema\TypesMap;
use Flow\ClickHouse\Tests\Double\ScriptedTransport;

use function Flow\ClickHouse\DSL\clickhouse_client;

final class ContextMother
{
    public static function any(): Context
    {
        return self::with();
    }

    /**
     * @param list<array{name: string, type: string}> $columns
     * @param array<string, mixed> $data
     */
    public static function with(array $columns = [], array $data = [], TypesMap $typesMap = new TypesMap()): Context
    {
        return new Context(clickhouse_client(new ScriptedTransport()), 'SELECT 1', [], $columns, $typesMap, $data);
    }
}
