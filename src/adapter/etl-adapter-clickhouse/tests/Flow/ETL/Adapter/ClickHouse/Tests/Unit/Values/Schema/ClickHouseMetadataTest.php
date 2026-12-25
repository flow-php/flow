<?php

declare(strict_types=1);

namespace Flow\ETL\Adapter\ClickHouse\Tests\Unit\Values\Schema;

use Flow\ETL\Adapter\ClickHouse\Values\Schema\ClickHouseMetadata;
use Flow\ETL\Values\Schema\Metadata;
use Generator;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;

final class ClickHouseMetadataTest extends TestCase
{
    /**
     * @return Generator<string, array{Metadata, array<string, bool|int|string>}>
     */
    public static function metadata(): Generator
    {
        yield 'alias' => [ClickHouseMetadata::alias('id + 1'), ['clickhouse_column_alias' => 'id + 1']];
        yield 'codec' => [ClickHouseMetadata::codec('Delta, ZSTD'), ['clickhouse_column_codec' => 'Delta, ZSTD']];
        yield 'comment' => [ClickHouseMetadata::comment('the day'), ['clickhouse_column_comment' => 'the day']];
        yield 'default' => [ClickHouseMetadata::default("'new'"), ['clickhouse_column_default' => "'new'"]];
        yield 'ephemeral' => [ClickHouseMetadata::ephemeral('now()'), ['clickhouse_column_ephemeral' => 'now()']];
        yield 'ephemeral without an expression' => [
            ClickHouseMetadata::ephemeral(),
            ['clickhouse_column_ephemeral' => true],
        ];
        yield 'materialized' => [
            ClickHouseMetadata::materialized('upper(raw)'),
            ['clickhouse_column_materialized' => 'upper(raw)'],
        ];
        yield 'precision' => [ClickHouseMetadata::precision(18), ['clickhouse_column_precision' => 18]];
        yield 'primary key' => [ClickHouseMetadata::primaryKey(1), ['clickhouse_column_primary_key' => 1]];
        yield 'primary key without a position' => [
            ClickHouseMetadata::primaryKey(),
            ['clickhouse_column_primary_key' => PHP_INT_MAX],
        ];
        yield 'scale' => [ClickHouseMetadata::scale(2), ['clickhouse_column_scale' => 2]];
        yield 'sorting key' => [ClickHouseMetadata::sortingKey(0), ['clickhouse_column_sorting_key' => 0]];
        yield 'sorting key without a position' => [
            ClickHouseMetadata::sortingKey(),
            ['clickhouse_column_sorting_key' => PHP_INT_MAX],
        ];
        yield 'ttl' => [
            ClickHouseMetadata::ttl('day + toIntervalDay(1)'),
            ['clickhouse_column_ttl' => 'day + toIntervalDay(1)'],
        ];
        yield 'type' => [ClickHouseMetadata::type('UInt64'), ['clickhouse_column_type' => 'UInt64']];
        yield 'merged' => [
            ClickHouseMetadata::precision(18)->merge(ClickHouseMetadata::scale(2)),
            ['clickhouse_column_precision' => 18, 'clickhouse_column_scale' => 2],
        ];
    }

    public function test_expressions_are_kept_as_written(): void
    {
        static::assertSame(
            [
                'clickhouse_column_alias' => 'id + 1',
                'clickhouse_column_default' => "'new'",
                'clickhouse_column_materialized' => 'toDate(created_at)',
            ],
            ClickHouseMetadata::alias('id + 1')
                ->merge(ClickHouseMetadata::default("'new'"))
                ->merge(ClickHouseMetadata::materialized('toDate(created_at)'))
                ->normalize(),
        );
    }

    /**
     * @param array<string, bool|int|string> $expected
     */
    #[DataProvider('metadata')]
    public function test_metadata(Metadata $metadata, array $expected): void
    {
        static::assertSame($expected, $metadata->normalize());
    }
}
