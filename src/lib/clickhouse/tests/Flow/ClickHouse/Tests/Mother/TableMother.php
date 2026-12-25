<?php

declare(strict_types=1);

namespace Flow\ClickHouse\Tests\Mother;

use Flow\ClickHouse\Schema\DefaultKind;
use Flow\ClickHouse\Schema\Table;

use function Flow\ClickHouse\DSL\clickhouse_column;
use function Flow\ClickHouse\DSL\clickhouse_table;
use function Flow\ClickHouse\DSL\clickhouse_table_options;

final class TableMother
{
    public static function full(string $name = 'orders', ?string $database = 'shop'): Table
    {
        return clickhouse_table(
            $name,
            [
                clickhouse_column('id', 'UInt64'),
                clickhouse_column('day', 'Date', DefaultKind::DEFAULT, 'toDate(created)', 'the day'),
                clickhouse_column('created', "DateTime64(3, 'UTC')", codec: 'Delta(8), ZSTD(1)'),
                clickhouse_column('price', 'Decimal(18, 2)', DefaultKind::DEFAULT, '0'),
                clickhouse_column('raw', 'String', DefaultKind::EPHEMERAL),
                clickhouse_column('raw_upper', 'String', DefaultKind::MATERIALIZED, 'upper(raw)'),
                clickhouse_column('next_id', 'UInt64', DefaultKind::ALIAS, 'id + 1'),
                clickhouse_column('note', 'String', ttl: 'day + toIntervalDay(1)'),
            ],
            clickhouse_table_options(
                engine: 'ReplacingMergeTree(created)',
                orderBy: ['id', 'day'],
                primaryKey: ['id'],
                partitionBy: 'toYYYYMM(day)',
                sampleBy: 'id',
                ttl: 'day + toIntervalYear(1)',
                settings: [
                    'index_granularity' => 4096,
                    'ratio_of_defaults_for_sparse_serialization' => 0.5,
                    'storage_policy' => 'default',
                    'deduplicate_merge_projection_mode' => 'drop',
                ],
                indexes: ['idx price TYPE minmax GRANULARITY 1', 'idx_set (id, note) TYPE set(100) GRANULARITY 4'],
                checks: ['positive CHECK price >= 0', 'known ASSUME id > 0'],
                projections: [
                    'by_day (SELECT day, count() GROUP BY day)',
                    "by_note (SELECT note, id WHERE note != 'a, (b' ORDER BY note)",
                ],
                comment: "it's a table",
            ),
            $database,
        );
    }

    public static function small(): Table
    {
        return clickhouse_table('orders', [clickhouse_column('id', 'UInt64')]);
    }
}
